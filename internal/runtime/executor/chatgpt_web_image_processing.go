package executor

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/color"
	stddraw "image/draw"
	"image/gif"
	"image/jpeg"
	"image/png"
	"mime"
	"net/http"
	"strings"

	imagewebp "github.com/gen2brain/webp"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	xdraw "golang.org/x/image/draw"
)

func processChatGPTWebOutputImage(
	ctx context.Context,
	imageData []byte,
	originalFormat string,
	requestedFormat string,
	outputCompression int,
	maxBytes int,
	sourceWidth int,
	sourceHeight int,
	needsResize bool,
	imageSizeMatch *helps.ChatGPTWebImageSizeMatch,
	imageConfig cliproxyexecutor.ChatGPTWebImageConfigSnapshot,
) ([]byte, int, int, error) {
	targetWidth, targetHeight := sourceWidth, sourceHeight
	if needsResize && imageSizeMatch != nil {
		targetWidth, targetHeight = imageSizeMatch.Width, imageSizeMatch.Height
	}
	estimatedBytes := estimateChatGPTWebImagePostProcessingBytes(
		sourceWidth,
		sourceHeight,
		targetWidth,
		targetHeight,
		needsResize,
		requestedFormat,
	)
	releaseMemory, errAcquire := acquireChatGPTWebTransientImageMemory(ctx, estimatedBytes)
	if errAcquire != nil {
		return nil, 0, 0, fmt.Errorf("wait for chatgpt web image post-processing memory: %w", errAcquire)
	}
	defer releaseMemory()

	var decoded image.Image
	var errDecode error
	if originalFormat == "gif" {
		// A GIF's first frame may cover only part of its logical canvas.
		var first image.Image
		first, errDecode = gif.Decode(bytes.NewReader(imageData))
		if errDecode == nil {
			canvas := image.NewRGBA(image.Rect(0, 0, sourceWidth, sourceHeight))
			stddraw.Draw(canvas, first.Bounds(), first, first.Bounds().Min, stddraw.Src)
			decoded = canvas
		}
	} else {
		decoded, _, errDecode = decodeAndValidateChatGPTWebOutputImage(imageData, "image/"+originalFormat)
	}
	if errDecode != nil {
		return nil, 0, 0, fmt.Errorf("decode chatgpt web %s image for post-processing: %w", originalFormat, errDecode)
	}
	processed := image.Image(decoded)
	if needsResize {
		crop := chatGPTWebImageCenterCrop(decoded.Bounds(), targetWidth, targetHeight)
		if crop.Empty() {
			return nil, 0, 0, errors.New("computed chatgpt web image crop is empty")
		}
		destination := image.NewRGBA(image.Rect(0, 0, targetWidth, targetHeight))
		scaler := xdraw.Scaler(xdraw.CatmullRom)
		if strings.EqualFold(strings.TrimSpace(imageConfig.ResizeFilter), config.ChatGPTWebResizeFilterApproxBiLinear) {
			scaler = xdraw.ApproxBiLinear
		}
		scaler.Scale(destination, destination.Bounds(), decoded, crop, xdraw.Src, nil)
		processed = destination
	}

	encoded, errEncode := encodeChatGPTWebOutputImage(
		processed,
		requestedFormat,
		outputCompression,
		maxBytes,
	)
	return encoded, processed.Bounds().Dx(), processed.Bounds().Dy(), errEncode
}

func processChatGPTWebGIFOutput(ctx context.Context, data []byte, controls helps.ChatGPTWebGIFControls, match *helps.ChatGPTWebImageSizeMatch, imageConfig cliproxyexecutor.ChatGPTWebImageConfigSnapshot, maxBytes int) ([]byte, int, int, error) {
	info, err := helps.InspectChatGPTWebGIF(ctx, bytes.NewReader(data), int64(chatGPTWebMaxOutputImagePixels))
	if err != nil {
		return nil, 0, 0, chatGPTWebImageAnimationError(err)
	}
	width, height := info.Width, info.Height
	if imageConfig.ResizeToRequestedSize && match != nil && helps.ChatGPTWebImageRatioMatches(width, height, match.RatioWidth, match.RatioHeight, imageConfig.OutputAspectRatioTolerance("gif")) {
		width, height = match.Width, match.Height
	}
	estimated := chatGPTWebGIFWorkingBytes(info, width, height)
	release, err := acquireChatGPTWebTransientImageMemory(ctx, estimated)
	if err != nil {
		return nil, 0, 0, err
	}
	defer release()
	output := &chatGPTWebBoundedBuffer{maxBytes: maxBytes}
	changed, err := helps.ProcessChatGPTWebGIF(ctx, data, controls.FrameCount, controls.FrameDurationMS, width, height, imageConfig.ResizeFilter == config.ChatGPTWebResizeFilterApproxBiLinear, output)
	if errors.Is(err, errChatGPTWebImageResponseBudgetExceeded) {
		return nil, 0, 0, chatGPTWebImagePostProcessingBudgetError()
	}
	if err != nil {
		return nil, 0, 0, chatGPTWebImageAnimationError(err)
	}
	if !changed {
		if len(data) > maxBytes {
			return nil, 0, 0, chatGPTWebImagePostProcessingBudgetError()
		}
		return data, width, height, nil
	}
	return output.Bytes(), width, height, nil
}

func chatGPTWebGIFWorkingBytes(info helps.ChatGPTWebGIFInfo, width, height int) int64 {
	decoded := saturatingChatGPTWebImageMultiply(info.Pixels, chatGPTWebDecodedImageBytesPerPixel)
	if width != info.Width || height != info.Height {
		decoded = saturatingChatGPTWebImageAdd(decoded, saturatingChatGPTWebImageMultiply(saturatingChatGPTWebImagePixels(info.Width, info.Height), 8))
		decoded = saturatingChatGPTWebImageAdd(decoded, saturatingChatGPTWebImageMultiply(saturatingChatGPTWebImagePixels(width, height), (info.Frames+2)*8))
	}
	return saturatingChatGPTWebImageAdd(decoded, 1<<20)
}

func chatGPTWebImageAnimationError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return statusErr{code: http.StatusBadGateway, msg: `{"error":{"message":"chatgpt web did not return a complete animation matching the requested GIF settings.","type":"server_error","code":"image_animation_mismatch"}}`, skipAuthResult: true}
}

func estimateChatGPTWebImagePostProcessingBytes(
	sourceWidth int,
	sourceHeight int,
	targetWidth int,
	targetHeight int,
	needsResize bool,
	requestedFormat string,
) int64 {
	sourcePixels := saturatingChatGPTWebImagePixels(sourceWidth, sourceHeight)
	targetPixels := sourcePixels
	if needsResize {
		targetPixels = saturatingChatGPTWebImagePixels(targetWidth, targetHeight)
	}
	estimatedBytes := saturatingChatGPTWebImageMultiply(sourcePixels, chatGPTWebDecodedImageBytesPerPixel)
	if needsResize {
		estimatedBytes = saturatingChatGPTWebImageAdd(
			estimatedBytes,
			saturatingChatGPTWebImageMultiply(targetPixels, 4),
		)
	}
	if requestedFormat == "jpeg" || requestedFormat == "webp" {
		estimatedBytes = saturatingChatGPTWebImageAdd(
			estimatedBytes,
			saturatingChatGPTWebImageMultiply(targetPixels, 4),
		)
	}
	// Reserve a conservative encoded-output allowance. The bounded encoder may
	// stop earlier, but keeping this memory in the admission estimate prevents
	// several large output buffers from growing concurrently without accounting.
	estimatedBytes = saturatingChatGPTWebImageAdd(
		estimatedBytes,
		saturatingChatGPTWebImageMultiply(targetPixels, 4),
	)
	return max(estimatedBytes, int64(1))
}

func saturatingChatGPTWebImagePixels(width, height int) int64 {
	if width <= 0 || height <= 0 || int64(width) > int64(^uint64(0)>>1)/int64(height) {
		return int64(^uint64(0) >> 1)
	}
	return int64(width) * int64(height)
}

func saturatingChatGPTWebImageMultiply(value int64, factor int) int64 {
	maxInt64 := int64(^uint64(0) >> 1)
	if value <= 0 || factor <= 0 {
		return 0
	}
	if value > maxInt64/int64(factor) {
		return maxInt64
	}
	return value * int64(factor)
}

func saturatingChatGPTWebImageAdd(left, right int64) int64 {
	maxInt64 := int64(^uint64(0) >> 1)
	if left >= maxInt64-right {
		return maxInt64
	}
	return left + right
}

type chatGPTWebBoundedBuffer struct {
	bytes.Buffer
	maxBytes int
}

func (buffer *chatGPTWebBoundedBuffer) Write(data []byte) (int, error) {
	if buffer == nil || len(data) > buffer.maxBytes-buffer.Len() {
		return 0, errChatGPTWebImageResponseBudgetExceeded
	}
	return buffer.Buffer.Write(data)
}

func encodeChatGPTWebOutputImage(source image.Image, outputFormat string, outputCompression, maxBytes int) ([]byte, error) {
	if source == nil {
		return nil, errors.New("chatgpt web image to encode is nil")
	}
	output := &chatGPTWebBoundedBuffer{maxBytes: maxBytes}
	var err error
	switch outputFormat {
	case "png":
		err = png.Encode(output, source)
	case "jpeg":
		// The standard JPEG encoder accepts qualities from 1 through 100, so map
		// the API's lowest quality value to its lowest effective encoder value.
		jpegQuality := max(outputCompression, 1)
		err = jpeg.Encode(output, flattenChatGPTWebImageOnWhite(source), &jpeg.Options{Quality: jpegQuality})
	case "webp":
		// The encoder treats zero as an omitted quality, so map the API's lowest
		// quality value to its lowest effective encoder value instead.
		webPQuality := max(outputCompression, 1)
		err = imagewebp.Encode(output, source, imagewebp.Options{Quality: webPQuality, Exact: true})
	default:
		return nil, fmt.Errorf("unsupported chatgpt web image output format %q", outputFormat)
	}
	if err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

func flattenChatGPTWebImageOnWhite(source image.Image) image.Image {
	bounds := source.Bounds()
	destination := image.NewRGBA(image.Rect(0, 0, bounds.Dx(), bounds.Dy()))
	stddraw.Draw(destination, destination.Bounds(), &image.Uniform{C: color.White}, image.Point{}, stddraw.Src)
	stddraw.Draw(destination, destination.Bounds(), source, bounds.Min, stddraw.Over)
	return destination
}

func resizeChatGPTWebImageToPNG(
	data []byte,
	match *helps.ChatGPTWebImageSizeMatch,
	snapshot cliproxyexecutor.ChatGPTWebImageConfigSnapshot,
	maxBytes int,
) ([]byte, bool, error) {
	if match == nil || match.Width <= 0 || match.Height <= 0 ||
		match.Width > config.MaxChatGPTWebMaxResizeEdgePixels || match.Height > config.MaxChatGPTWebMaxResizeEdgePixels {
		return nil, false, nil
	}
	imageConfig, err := chatGPTWebOutputImageConfig(data, "image/"+chatGPTWebImageOutputFormat(data))
	if err != nil {
		return nil, false, err
	}
	if !helps.ChatGPTWebImageRatioMatches(
		imageConfig.Width,
		imageConfig.Height,
		match.RatioWidth,
		match.RatioHeight,
		snapshot.AspectRatioMaxErrorPercent,
	) {
		return nil, false, nil
	}
	if imageConfig.Width == match.Width && imageConfig.Height == match.Height && chatGPTWebImageOutputFormat(data) == "png" {
		return nil, false, nil
	}
	decoded, _, err := decodeAndValidateChatGPTWebOutputImage(data, "image/"+chatGPTWebImageOutputFormat(data))
	if err != nil {
		return nil, false, err
	}
	crop := chatGPTWebImageCenterCrop(decoded.Bounds(), match.Width, match.Height)
	if crop.Empty() {
		return nil, false, errors.New("computed image crop is empty")
	}
	destination := image.NewRGBA(image.Rect(0, 0, match.Width, match.Height))
	scaler := xdraw.Scaler(xdraw.CatmullRom)
	if strings.EqualFold(strings.TrimSpace(snapshot.ResizeFilter), config.ChatGPTWebResizeFilterApproxBiLinear) {
		scaler = xdraw.ApproxBiLinear
	}
	scaler.Scale(destination, destination.Bounds(), decoded, crop, xdraw.Src, nil)
	output := &chatGPTWebBoundedBuffer{maxBytes: maxBytes}
	if err = png.Encode(output, destination); err != nil {
		if errors.Is(err, errChatGPTWebImageResponseBudgetExceeded) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return output.Bytes(), true, nil
}

func chatGPTWebImageCenterCrop(bounds image.Rectangle, targetWidth, targetHeight int) image.Rectangle {
	sourceWidth := bounds.Dx()
	sourceHeight := bounds.Dy()
	if sourceWidth <= 0 || sourceHeight <= 0 || targetWidth <= 0 || targetHeight <= 0 {
		return image.Rectangle{}
	}
	cropWidth := sourceWidth
	cropHeight := sourceHeight
	left := int64(sourceWidth) * int64(targetHeight)
	right := int64(sourceHeight) * int64(targetWidth)
	if left > right {
		cropWidth = int((int64(sourceHeight)*int64(targetWidth) + int64(targetHeight)/2) / int64(targetHeight))
	} else if left < right {
		cropHeight = int((int64(sourceWidth)*int64(targetHeight) + int64(targetWidth)/2) / int64(targetWidth))
	}
	cropWidth = min(max(cropWidth, 1), sourceWidth)
	cropHeight = min(max(cropHeight, 1), sourceHeight)
	minX := bounds.Min.X + (sourceWidth-cropWidth)/2
	minY := bounds.Min.Y + (sourceHeight-cropHeight)/2
	return image.Rect(minX, minY, minX+cropWidth, minY+cropHeight)
}

func convertChatGPTWebImageToPNG(data []byte, outputFormat string) ([]byte, error) {
	return convertChatGPTWebImageToPNGWithLimit(data, outputFormat, chatGPTWebMaxImageResponseBytes)
}

func convertChatGPTWebImageToPNGWithLimit(data []byte, outputFormat string, maxBytes int) ([]byte, error) {
	mimeType := "image/" + strings.TrimSpace(outputFormat)
	if outputFormat == "jpeg" {
		mimeType = "image/jpeg"
	}
	decoded, _, err := decodeAndValidateChatGPTWebOutputImage(data, mimeType)
	if err != nil {
		return nil, err
	}
	output := &chatGPTWebBoundedBuffer{maxBytes: maxBytes}
	if err = png.Encode(output, decoded); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

func chatGPTWebImageConfig(data []byte, mimeType string) (image.Config, error) {
	imageConfig, err := decodeChatGPTWebImageConfig(data, mimeType)
	if err != nil {
		return image.Config{}, err
	}
	return imageConfig, validateChatGPTWebImageConfig(imageConfig)
}

func chatGPTWebReferenceImageConfig(data []byte, mimeType string) (image.Config, error) {
	imageConfig, err := decodeChatGPTWebImageConfig(data, mimeType)
	if err != nil {
		return image.Config{}, err
	}
	if imageConfig.Width <= 0 || imageConfig.Height <= 0 {
		return image.Config{}, errors.New("image dimensions must be positive")
	}
	return imageConfig, nil
}

func chatGPTWebOutputImageConfig(data []byte, mimeType string) (image.Config, error) {
	imageConfig, err := decodeChatGPTWebImageConfig(data, mimeType)
	if err != nil {
		return image.Config{}, err
	}
	return imageConfig, validateChatGPTWebOutputImageConfig(imageConfig)
}

func decodeChatGPTWebImageConfig(data []byte, mimeType string) (image.Config, error) {
	imageConfig, detected, err := helps.DetectChatGPTWebImageMIME(bytes.NewReader(data))
	if err == nil {
		declared := helps.CanonicalChatGPTWebImageMIME(mimeType)
		if declared != detected {
			if declared == "" {
				declared = strings.ToLower(strings.TrimSpace(mimeType))
			}
			return image.Config{}, &helps.ChatGPTWebImageMIMEMismatchError{Declared: declared, Detected: detected}
		}
		return imageConfig, nil
	}
	if !strings.EqualFold(strings.TrimSpace(mimeType), "image/webp") {
		return image.Config{}, err
	}
	width, height, ok := chatGPTWebWebPDimensions(data)
	if !ok {
		return image.Config{}, err
	}
	return image.Config{Width: width, Height: height}, nil
}

func decodeAndValidateChatGPTWebOutputImage(data []byte, mimeType string) (image.Image, image.Config, error) {
	return decodeAndValidateChatGPTWebImageWithConfig(data, mimeType, chatGPTWebOutputImageConfig)
}

func decodeAndValidateChatGPTWebImageWithConfig(
	data []byte,
	mimeType string,
	decodeConfig func([]byte, string) (image.Config, error),
) (image.Image, image.Config, error) {
	imageConfig, err := decodeConfig(data, mimeType)
	if err != nil {
		return nil, image.Config{}, err
	}
	decoded, err := decodeAndValidateChatGPTWebImageAgainstConfig(data, imageConfig)
	if err != nil {
		return nil, image.Config{}, err
	}
	return decoded, imageConfig, nil
}

func decodeAndValidateChatGPTWebImageAgainstConfig(data []byte, imageConfig image.Config) (image.Image, error) {
	decoded, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	bounds := decoded.Bounds()
	if bounds.Dx() != imageConfig.Width || bounds.Dy() != imageConfig.Height {
		return nil, errors.New("decoded image dimensions do not match its header")
	}
	return decoded, nil
}

func validateChatGPTWebImageConfig(imageConfig image.Config) error {
	if imageConfig.Width <= 0 || imageConfig.Height <= 0 {
		return errors.New("image dimensions must be positive")
	}
	pixels := int64(imageConfig.Width) * int64(imageConfig.Height)
	if pixels > chatGPTWebMaxImagePixels {
		return fmt.Errorf("image dimensions exceed %d pixels", chatGPTWebMaxImagePixels)
	}
	return nil
}

func validateChatGPTWebOutputImageConfig(imageConfig image.Config) error {
	if imageConfig.Width <= 0 || imageConfig.Height <= 0 {
		return errors.New("image dimensions must be positive")
	}
	if imageConfig.Width > config.MaxChatGPTWebMaxResizeEdgePixels || imageConfig.Height > config.MaxChatGPTWebMaxResizeEdgePixels {
		return fmt.Errorf("image dimensions exceed %d pixels per edge", config.MaxChatGPTWebMaxResizeEdgePixels)
	}
	pixels := int64(imageConfig.Width) * int64(imageConfig.Height)
	if pixels > chatGPTWebMaxOutputImagePixels {
		return fmt.Errorf("image dimensions exceed %d pixels", chatGPTWebMaxOutputImagePixels)
	}
	return nil
}

func chatGPTWebWebPDimensions(data []byte) (int, int, bool) {
	if len(data) < 30 || string(data[:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
		return 0, 0, false
	}
	switch string(data[12:16]) {
	case "VP8X":
		width := 1 + int(data[24]) + int(data[25])<<8 + int(data[26])<<16
		height := 1 + int(data[27]) + int(data[28])<<8 + int(data[29])<<16
		return width, height, width > 0 && height > 0
	case "VP8L":
		if len(data) < 25 || data[20] != 0x2f {
			return 0, 0, false
		}
		width := 1 + int(data[21]) + int(data[22]&0x3f)<<8
		height := 1 + int(data[22]>>6) + int(data[23])<<2 + int(data[24]&0x0f)<<10
		return width, height, width > 0 && height > 0
	case "VP8 ":
		for index := 20; index+9 < len(data); index++ {
			if data[index] == 0x9d && data[index+1] == 0x01 && data[index+2] == 0x2a {
				width := int(binary.LittleEndian.Uint16(data[index+3:index+5]) & 0x3fff)
				height := int(binary.LittleEndian.Uint16(data[index+5:index+7]) & 0x3fff)
				return width, height, width > 0 && height > 0
			}
		}
	}
	return 0, 0, false
}

func decodeChatGPTWebImageReference(value string) ([]byte, string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, "", errors.New("image reference is empty")
	}
	mimeType := "image/png"
	payload := value
	if strings.HasPrefix(strings.ToLower(value), "data:") {
		comma := strings.IndexByte(value, ',')
		if comma < 0 {
			return nil, "", errors.New("invalid image data URL")
		}
		metadata := value[5:comma]
		payload = value[comma+1:]
		if semicolon := strings.IndexByte(metadata, ';'); semicolon >= 0 {
			mimeType = strings.TrimSpace(metadata[:semicolon])
		} else if strings.TrimSpace(metadata) != "" {
			mimeType = strings.TrimSpace(metadata)
		}
		if !strings.Contains(strings.ToLower(metadata), ";base64") {
			return nil, "", errors.New("image data URL must use base64 encoding")
		}
	}
	if _, err := chatGPTWebEncodedImageSize(payload, chatGPTWebMaxImageBytes); err != nil {
		return nil, "", err
	}
	data, err := base64.StdEncoding.DecodeString(payload)
	if err != nil {
		return nil, "", fmt.Errorf("decode image base64: %w", err)
	}
	if !strings.HasPrefix(strings.ToLower(mimeType), "image/") {
		return nil, "", fmt.Errorf("unsupported image MIME type %q", mimeType)
	}
	return data, strings.ToLower(mimeType), nil
}

func validateChatGPTWebImageRequest(request *helps.ChatGPTWebImageRequest, remoteEnabled ...bool) error {
	if request == nil {
		return nil
	}
	size := strings.ToLower(strings.TrimSpace(request.Size))
	defaultSize := size == "" || size == "auto" ||
		(size == "1024x1024" && strings.EqualFold(strings.TrimSpace(request.Action), "edit"))
	if !defaultSize {
		return statusErr{
			code:           http.StatusBadRequest,
			msg:            "chatgpt web does not support an exact image size",
			skipAuthResult: true,
			retryOtherAuth: true,
		}
	}
	if quality := strings.TrimSpace(request.Quality); quality != "" && !strings.EqualFold(quality, "auto") {
		return statusErr{
			code:           http.StatusBadRequest,
			msg:            "chatgpt web does not support an exact image quality",
			skipAuthResult: true,
			retryOtherAuth: true,
		}
	}
	outputFormat := normalizeChatGPTWebImageOutputFormat(request.OutputFormat)
	if outputFormat != "png" && outputFormat != "jpeg" && outputFormat != "webp" && outputFormat != "gif" {
		return statusErr{
			code:           http.StatusBadRequest,
			msg:            "chatgpt web does not support the requested image output format",
			skipAuthResult: true,
			retryOtherAuth: true,
		}
	}
	if err := helps.ValidateChatGPTWebAnimationControls(outputFormat, request.FrameCount, request.FrameDurationMS); err != nil {
		return statusErr{code: http.StatusBadRequest, msg: err.Error(), skipAuthResult: true}
	}
	if outputFormat == "gif" && (request.MaskURL != "" || request.OutputCompression != 100) {
		return statusErr{code: http.StatusBadRequest, msg: "chatgpt web GIF output does not support masks or custom output_compression", skipAuthResult: true}
	}
	if request.OutputCompression < 0 || request.OutputCompression > 100 ||
		(outputFormat == "png" && request.OutputCompression != 100) {
		return statusErr{
			code:           http.StatusBadRequest,
			msg:            "chatgpt web does not support the requested image output compression",
			skipAuthResult: true,
			retryOtherAuth: true,
		}
	}
	references := append([]string(nil), request.Images...)
	if mask := strings.TrimSpace(request.MaskURL); mask != "" {
		references = append(references, mask)
	}
	allowRemote := len(remoteEnabled) > 0 && remoteEnabled[0]
	if err := validateChatGPTWebImageReferences(references, allowRemote); err != nil {
		return err
	}
	return nil
}

func prepareChatGPTWebImageMask(request *helps.ChatGPTWebImageRequest) error {
	return prepareChatGPTWebImageMaskWithLimits(request, chatGPTWebMaxImageBytes, chatGPTWebMaxImageRequestBytes)
}

func prepareChatGPTWebImageMaskWithLimits(request *helps.ChatGPTWebImageRequest, maxImageBytes, maxTotalBytes int) error {
	if request == nil || strings.TrimSpace(request.MaskURL) == "" {
		return nil
	}
	if len(request.Images) == 0 {
		return statusErr{code: http.StatusBadRequest, msg: "image mask requires an input image", skipAuthResult: true}
	}
	maskImageIndex := request.MaskImageIndex
	if maskImageIndex < 0 || maskImageIndex >= len(request.Images) {
		return statusErr{code: http.StatusBadRequest, msg: "image mask target is invalid", skipAuthResult: true}
	}
	composited, err := compositeChatGPTWebMask(request.Images[maskImageIndex], request.MaskURL)
	if err != nil {
		var unsupportedTool *helps.ChatGPTWebUnsupportedToolError
		return statusErr{
			code:           http.StatusBadRequest,
			msg:            err.Error(),
			skipAuthResult: true,
			retryOtherAuth: errors.As(err, &unsupportedTool),
		}
	}
	request.Images = append([]string(nil), request.Images...)
	request.Images[maskImageIndex] = composited
	request.MaskURL = ""
	if err := helps.ValidateChatGPTWebImageReferences(request.Images, maxImageBytes, maxTotalBytes); err != nil {
		return statusErr{
			code:           http.StatusRequestEntityTooLarge,
			msg:            err.Error(),
			skipAuthResult: true,
		}
	}
	return nil
}

func ignoreUnsupportedChatGPTWebImageParams(request *helps.ChatGPTWebImageRequest) {
	if request == nil {
		return
	}
	request.Size = ""
	if quality := strings.TrimSpace(request.Quality); quality != "" && !strings.EqualFold(quality, "auto") {
		request.Quality = "auto"
	}
	if outputFormat := normalizeChatGPTWebImageOutputFormat(request.OutputFormat); outputFormat != "png" && outputFormat != "jpeg" && outputFormat != "webp" && outputFormat != "gif" {
		request.OutputFormat = "png"
		request.OutputCompression = 100
	} else if outputFormat == "png" && request.OutputCompression != 100 {
		request.OutputCompression = 100
	}
}

func chatGPTWebEncodedImageSize(value string, maxBytes int) (int, error) {
	return helps.ChatGPTWebEncodedImageSize(value, maxBytes)
}

func compositeChatGPTWebMask(imageURL, maskURL string) (string, error) {
	imageData, imageMIME, err := decodeChatGPTWebImageReference(imageURL)
	if err != nil {
		return "", err
	}
	maskData, maskMIME, err := decodeChatGPTWebImageReference(maskURL)
	if err != nil {
		return "", err
	}
	if imageMIME == "image/webp" || maskMIME == "image/webp" {
		return "", &helps.ChatGPTWebUnsupportedToolError{
			Message: "WebP mask compositing is not supported for ChatGPT Web; use PNG, JPEG, or GIF",
		}
	}
	sourceConfig, err := chatGPTWebImageConfig(imageData, imageMIME)
	if err != nil {
		return "", fmt.Errorf("decode input image dimensions: %w", err)
	}
	maskConfig, err := chatGPTWebImageConfig(maskData, maskMIME)
	if err != nil {
		return "", fmt.Errorf("decode image mask dimensions: %w", err)
	}
	if sourceConfig.Width != maskConfig.Width || sourceConfig.Height != maskConfig.Height {
		return "", errors.New("image mask dimensions must match the input image")
	}
	if err := validateChatGPTWebImageEditMemory(sourceConfig); err != nil {
		return "", err
	}
	source, _, err := image.Decode(bytes.NewReader(imageData))
	if err != nil {
		return "", fmt.Errorf("decode input image: %w", err)
	}
	mask, _, err := image.Decode(bytes.NewReader(maskData))
	if err != nil {
		return "", fmt.Errorf("decode image mask: %w", err)
	}
	bounds := source.Bounds()
	if mask.Bounds().Dx() != bounds.Dx() || mask.Bounds().Dy() != bounds.Dy() {
		return "", errors.New("image mask dimensions must match the input image")
	}
	result := &chatGPTWebMaskedImage{
		source: source,
		mask:   mask,
		bounds: image.Rect(0, 0, bounds.Dx(), bounds.Dy()),
	}
	var output strings.Builder
	output.WriteString("data:image/png;base64,")
	encoder := base64.NewEncoder(base64.StdEncoding, &output)
	if err := png.Encode(encoder, result); err != nil {
		return "", fmt.Errorf("encode masked image: %w", err)
	}
	if err := encoder.Close(); err != nil {
		return "", fmt.Errorf("finish masked image encoding: %w", err)
	}
	return output.String(), nil
}

func validateChatGPTWebImageEditMemory(config image.Config) error {
	pixels := int64(config.Width) * int64(config.Height)
	if pixels > int64(chatGPTWebMaxImageEditDecodedBytes/chatGPTWebImageEditBytesPerPixel) {
		return fmt.Errorf("image edit decoded data exceeds %d bytes", chatGPTWebMaxImageEditDecodedBytes)
	}
	return nil
}

type chatGPTWebMaskedImage struct {
	source image.Image
	mask   image.Image
	bounds image.Rectangle
}

func (*chatGPTWebMaskedImage) ColorModel() color.Model {
	return color.NRGBAModel
}

func (masked *chatGPTWebMaskedImage) Bounds() image.Rectangle {
	return masked.bounds
}

func (masked *chatGPTWebMaskedImage) At(x, y int) color.Color {
	sourceBounds := masked.source.Bounds()
	maskBounds := masked.mask.Bounds()
	sourceColor := color.NRGBAModel.Convert(masked.source.At(
		sourceBounds.Min.X+x-masked.bounds.Min.X,
		sourceBounds.Min.Y+y-masked.bounds.Min.Y,
	)).(color.NRGBA)
	_, _, _, maskAlpha := masked.mask.At(
		maskBounds.Min.X+x-masked.bounds.Min.X,
		maskBounds.Min.Y+y-masked.bounds.Min.Y,
	).RGBA()
	sourceColor.A = uint8((uint32(sourceColor.A)*maskAlpha + 0x7fff) / 0xffff)
	return sourceColor
}

func normalizeChatGPTWebImageOutputFormat(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "":
		return "png"
	case "jpg", "jpeg":
		return "jpeg"
	case "png", "gif", "webp":
		return strings.ToLower(strings.TrimSpace(value))
	default:
		return ""
	}
}

func chatGPTWebImageOutputFormat(data []byte) string {
	if len(data) >= 12 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WEBP" {
		return "webp"
	}
	switch http.DetectContentType(data) {
	case "image/png":
		return "png"
	case "image/jpeg":
		return "jpeg"
	case "image/gif":
		return "gif"
	case "image/webp":
		return "webp"
	default:
		return ""
	}
}

func extensionForChatGPTWebMIME(mimeType string) string {
	switch strings.ToLower(strings.TrimSpace(mimeType)) {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	default:
		extensions, _ := mime.ExtensionsByType(mimeType)
		if len(extensions) > 0 {
			return extensions[0]
		}
		return ""
	}
}
