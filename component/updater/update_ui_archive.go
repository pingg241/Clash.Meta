package updater

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type uiCompressionType uint8

const (
	uiCompressionUnknown uiCompressionType = iota
	uiCompressionZip
	uiCompressionTarGzip
)

type uiArchiveLimits struct {
	fileSize     int64
	expandedSize int64
	entries      int
}

var defaultUIArchiveLimits = uiArchiveLimits{
	fileSize:     maxUIFileSize,
	expandedSize: maxUIExpandedSize,
	entries:      maxUIArchiveEntries,
}

type uiArchiveExtractor struct {
	ctx       context.Context
	dest      string
	entries   int
	files     int
	expanded  int64
	seenPaths map[string]struct{}
	limits    uiArchiveLimits
}

func extractUIArchive(ctx context.Context, archivePath, destination string) error {
	return extractUIArchiveWithLimits(ctx, archivePath, destination, defaultUIArchiveLimits)
}

func extractUIArchiveWithLimits(ctx context.Context, archivePath, destination string, limits uiArchiveLimits) error {
	if limits.fileSize <= 0 || limits.expandedSize <= 0 || limits.entries <= 0 {
		return errors.New("invalid UI archive limits")
	}
	compression, err := detectUICompression(archivePath)
	if err != nil {
		return err
	}
	extractor := &uiArchiveExtractor{
		ctx:       ctx,
		dest:      destination,
		seenPaths: make(map[string]struct{}),
		limits:    limits,
	}
	switch compression {
	case uiCompressionZip:
		err = extractor.unzip(archivePath)
	case uiCompressionTarGzip:
		err = extractor.untarGzip(archivePath)
	default:
		err = errors.New("unknown or unsupported UI archive type")
	}
	if err != nil {
		return err
	}
	if extractor.files == 0 {
		return errors.New("UI archive contains no regular files")
	}
	return nil
}

func detectUICompression(archivePath string) (uiCompressionType, error) {
	file, err := os.Open(archivePath)
	if err != nil {
		return uiCompressionUnknown, err
	}
	defer file.Close()
	header := make([]byte, 4)
	if _, err := io.ReadFull(file, header); err != nil {
		return uiCompressionUnknown, fmt.Errorf("read UI archive header: %w", err)
	}
	if header[0] == 0x50 && header[1] == 0x4b && header[2] == 0x03 && header[3] == 0x04 {
		return uiCompressionZip, nil
	}
	if header[0] == 0x1f && header[1] == 0x8b {
		return uiCompressionTarGzip, nil
	}
	return uiCompressionUnknown, nil
}

func (extractor *uiArchiveExtractor) unzip(archivePath string) error {
	file, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if err := validateUIZipDirectory(file, info.Size(), extractor.limits.entries); err != nil {
		return err
	}
	archive, err := zip.NewReader(file, info.Size())
	if err != nil {
		return err
	}
	if len(archive.File) > extractor.limits.entries {
		return fmt.Errorf("UI archive entries %d exceed limit %d", len(archive.File), extractor.limits.entries)
	}
	for _, entry := range archive.File {
		if err := extractor.ctx.Err(); err != nil {
			return err
		}
		mode := entry.Mode()
		isDirectory := entry.FileInfo().IsDir()
		path, err := extractor.registerPath(entry.Name, isDirectory)
		if err != nil {
			return err
		}
		if isDirectory {
			if err := os.MkdirAll(path, 0o755); err != nil {
				return err
			}
			continue
		}
		if !mode.IsRegular() {
			return fmt.Errorf("unsupported ZIP entry type %s: %s", mode.Type(), entry.Name)
		}
		declared := int64(entry.UncompressedSize64)
		if err := extractor.validateDeclaredSize(entry.Name, declared); err != nil {
			return err
		}
		reader, err := entry.Open()
		if err != nil {
			return err
		}
		err = extractor.writeFile(path, mode.Perm(), reader, declared)
		closeErr := reader.Close()
		if err != nil || closeErr != nil {
			return errors.Join(err, closeErr)
		}
	}
	return nil
}

func (extractor *uiArchiveExtractor) untarGzip(archivePath string) error {
	file, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer file.Close()
	gzipReader, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gzipReader.Close()
	streamLimit := extractor.limits.expandedSize + int64(extractor.limits.entries)*4096 + 1<<20
	limitedStream := &io.LimitedReader{
		R: &contextReader{ctx: extractor.ctx, reader: gzipReader},
		N: streamLimit + 1,
	}
	archive := tar.NewReader(limitedStream)
	for {
		if err := extractor.ctx.Err(); err != nil {
			return err
		}
		entry, err := archive.Next()
		if err == io.EOF {
			if _, drainErr := io.Copy(io.Discard, limitedStream); drainErr != nil {
				return drainErr
			}
			if limitedStream.N <= 0 {
				return fmt.Errorf("UI TAR stream exceeds limit %d", streamLimit)
			}
			return nil
		}
		if err != nil {
			if limitedStream.N <= 0 {
				return fmt.Errorf("UI TAR stream exceeds limit %d", streamLimit)
			}
			return err
		}
		isDirectory := entry.Typeflag == tar.TypeDir
		path, err := extractor.registerPath(entry.Name, isDirectory)
		if err != nil {
			return err
		}
		switch entry.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(path, 0o755); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := extractor.validateDeclaredSize(entry.Name, entry.Size); err != nil {
				return err
			}
			if err := extractor.writeFile(path, os.FileMode(entry.Mode).Perm(), archive, entry.Size); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported TAR entry type %d: %s", entry.Typeflag, entry.Name)
		}
	}
}

func (extractor *uiArchiveExtractor) registerPath(name string, directory bool) (string, error) {
	extractor.entries++
	if extractor.entries > extractor.limits.entries {
		return "", fmt.Errorf("UI archive entries exceed limit %d", extractor.limits.entries)
	}
	if name == "" || strings.ContainsRune(name, 0) {
		return "", errors.New("UI archive contains an invalid empty path")
	}
	portableName := strings.ReplaceAll(name, "\\", "/")
	localName := filepath.FromSlash(portableName)
	if filepath.IsAbs(localName) || filepath.VolumeName(localName) != "" {
		return "", fmt.Errorf("UI archive path is absolute: %s", name)
	}
	cleanName := filepath.Clean(localName)
	if !filepath.IsLocal(cleanName) {
		return "", fmt.Errorf("UI archive path escapes destination: %s", name)
	}
	if cleanName == "." && !directory {
		return "", fmt.Errorf("UI archive file has no local name: %s", name)
	}
	for _, segment := range strings.Split(filepath.ToSlash(cleanName), "/") {
		if err := validateUIPathSegment(segment); err != nil {
			return "", fmt.Errorf("invalid UI archive path %s: %w", name, err)
		}
	}
	canonical := strings.ToLower(filepath.ToSlash(cleanName))
	if _, exists := extractor.seenPaths[canonical]; exists {
		return "", fmt.Errorf("UI archive contains duplicate path: %s", name)
	}
	extractor.seenPaths[canonical] = struct{}{}
	target := filepath.Join(extractor.dest, cleanName)
	relative, err := filepath.Rel(extractor.dest, target)
	if err != nil || !filepath.IsLocal(relative) {
		return "", fmt.Errorf("UI archive path escapes destination: %s", name)
	}
	return target, nil
}

func validateUIZipDirectory(file *os.File, size int64, entryLimit int) error {
	const (
		endOfDirectorySize = 22
		maxZipCommentSize  = 1<<16 - 1
	)
	if size < endOfDirectorySize {
		return errors.New("ZIP archive is missing its end-of-directory record")
	}
	tailSize := int64(endOfDirectorySize + maxZipCommentSize)
	if size < tailSize {
		tailSize = size
	}
	tail := make([]byte, tailSize)
	if _, err := file.ReadAt(tail, size-tailSize); err != nil {
		return err
	}
	for offset := len(tail) - endOfDirectorySize; offset >= 0; offset-- {
		if binary.LittleEndian.Uint32(tail[offset:]) != 0x06054b50 {
			continue
		}
		commentSize := int(binary.LittleEndian.Uint16(tail[offset+20:]))
		if offset+endOfDirectorySize+commentSize != len(tail) {
			continue
		}
		if binary.LittleEndian.Uint16(tail[offset+4:]) != 0 || binary.LittleEndian.Uint16(tail[offset+6:]) != 0 {
			return errors.New("multi-disk ZIP archives are unsupported")
		}
		entries := binary.LittleEndian.Uint16(tail[offset+10:])
		if entries == 0xffff {
			return errors.New("ZIP64 UI archives are unsupported")
		}
		directorySize := binary.LittleEndian.Uint32(tail[offset+12:])
		directoryOffset := binary.LittleEndian.Uint32(tail[offset+16:])
		if directorySize == 0xffffffff || directoryOffset == 0xffffffff {
			return errors.New("ZIP64 UI archives are unsupported")
		}
		if uint64(directoryOffset)+uint64(directorySize) > uint64(size) {
			return errors.New("ZIP central directory exceeds archive bounds")
		}
		maxDirectorySize := uint64(entryLimit) * 2048
		if uint64(directorySize) > maxDirectorySize {
			return fmt.Errorf("UI ZIP directory size %d exceeds limit %d", directorySize, maxDirectorySize)
		}
		if int(entries) > entryLimit {
			return fmt.Errorf("UI archive entries %d exceed limit %d", entries, entryLimit)
		}
		return nil
	}
	return errors.New("ZIP archive is missing its end-of-directory record")
}

func validateUIPathSegment(segment string) error {
	if segment == "" || segment == "." {
		return nil
	}
	if strings.Contains(segment, ":") {
		return errors.New("path segment contains a volume or stream separator")
	}
	if strings.TrimRight(segment, " .") != segment {
		return errors.New("path segment has a Windows-ambiguous suffix")
	}
	base := strings.ToLower(strings.SplitN(segment, ".", 2)[0])
	if base == "con" || base == "prn" || base == "aux" || base == "nul" ||
		(len(base) == 4 && (strings.HasPrefix(base, "com") || strings.HasPrefix(base, "lpt")) && base[3] >= '1' && base[3] <= '9') {
		return errors.New("path segment uses a reserved device name")
	}
	return nil
}

func (extractor *uiArchiveExtractor) validateDeclaredSize(name string, size int64) error {
	if size < 0 {
		return fmt.Errorf("UI archive file has negative size: %s", name)
	}
	if size > extractor.limits.fileSize {
		return fmt.Errorf("UI archive file %s size %d exceeds limit %d", name, size, extractor.limits.fileSize)
	}
	if extractor.expanded > extractor.limits.expandedSize-size {
		return fmt.Errorf("UI archive expanded size exceeds limit %d", extractor.limits.expandedSize)
	}
	return nil
}

func (extractor *uiArchiveExtractor) writeFile(path string, mode os.FileMode, reader io.Reader, declared int64) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if mode == 0 {
		mode = 0o644
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode.Perm())
	if err != nil {
		return err
	}
	written, copyErr := copyUIArchiveFile(extractor.ctx, file, reader, extractor.limits.fileSize, extractor.limits.expandedSize-extractor.expanded)
	closeErr := file.Close()
	if copyErr != nil || closeErr != nil {
		return errors.Join(copyErr, closeErr)
	}
	if written != declared {
		return fmt.Errorf("UI archive file size mismatch: got %d, want %d", written, declared)
	}
	extractor.expanded += written
	extractor.files++
	return nil
}

func copyUIArchiveFile(ctx context.Context, destination io.Writer, source io.Reader, fileLimit, totalRemaining int64) (int64, error) {
	limit := fileLimit
	if totalRemaining < limit {
		limit = totalRemaining
	}
	buffer := make([]byte, 32<<10)
	var written int64
	for {
		if err := ctx.Err(); err != nil {
			return written, err
		}
		read, readErr := source.Read(buffer)
		if read > 0 {
			if int64(read) > limit-written {
				return written, fmt.Errorf("UI archive expanded data exceeds limit")
			}
			count, writeErr := destination.Write(buffer[:read])
			written += int64(count)
			if writeErr != nil {
				return written, writeErr
			}
			if count != read {
				return written, io.ErrShortWrite
			}
		}
		if readErr == io.EOF {
			return written, nil
		}
		if readErr != nil {
			return written, readErr
		}
	}
}

func selectUIRoot(staging string) (string, error) {
	entries, err := os.ReadDir(staging)
	if err != nil {
		return "", err
	}
	if len(entries) == 0 {
		return "", errors.New("UI archive extracted an empty directory")
	}
	if len(entries) == 1 && entries[0].IsDir() {
		return filepath.Join(staging, entries[0].Name()), nil
	}
	return staging, nil
}
