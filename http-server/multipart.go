package httpserver

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"

	"github.com/gokoda/core/errs"
)

// File is an uploaded file read into memory.
type File struct {
	Field       string // the form field name
	Name        string // the client's file name, without any path
	ContentType string // sniffed from the content, not trusted from the client
	Data        []byte
}

// FileLimits bound an upload.
type FileLimits struct {
	MaxFileBytes  int64    // per file (default 10 MiB)
	MaxFiles      int      // default 10
	MaxTotalBytes int64    // files and fields together (default 32 MiB)
	AllowedTypes  []string // sniffed content types to accept, e.g. "image/png", "application/pdf"; empty accepts any
}

func (l FileLimits) withDefaults() FileLimits {
	if l.MaxFileBytes <= 0 {
		l.MaxFileBytes = 10 << 20
	}
	if l.MaxFiles <= 0 {
		l.MaxFiles = 10
	}
	if l.MaxTotalBytes <= 0 {
		l.MaxTotalBytes = 32 << 20
	}
	return l
}

// Files reads a multipart/form-data request: the uploaded files and the
// plain form fields. It streams the body part by part, so limits are
// enforced before anything large is held in memory. Violations are
// errs.KindInvalid errors with codes not_multipart, file_too_large,
// too_many_files, upload_too_large and file_type_not_allowed.
//
// The server's MaxBodyBytes still applies: raise it for upload routes.
func Files(r *http.Request, limits FileLimits) ([]File, map[string]string, error) {
	l := limits.withDefaults()
	mr, err := r.MultipartReader()
	if err != nil {
		return nil, nil, errs.Invalid("request must be multipart/form-data").WithCode("not_multipart")
	}
	var files []File
	fields := map[string]string{}
	var total int64
	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, bodyError(err, "malformed multipart body")
		}
		limit := l.MaxTotalBytes - total
		isFile := part.FileName() != ""
		if isFile {
			if len(files) == l.MaxFiles {
				return nil, nil, errs.Invalid("at most %d files may be uploaded", l.MaxFiles).WithCode("too_many_files")
			}
			limit = min(limit, l.MaxFileBytes)
		}
		data, err := io.ReadAll(io.LimitReader(part, limit+1))
		if err != nil {
			return nil, nil, bodyError(err, "upload could not be read")
		}
		if int64(len(data)) > limit {
			if isFile && limit == l.MaxFileBytes {
				return nil, nil, errs.Invalid("file %q is larger than %d bytes", part.FileName(), l.MaxFileBytes).
					WithCode("file_too_large").WithDetail("field", part.FormName())
			}
			return nil, nil, errs.Invalid("upload is larger than %d bytes", l.MaxTotalBytes).WithCode("upload_too_large")
		}
		total += int64(len(data))
		if !isFile {
			fields[part.FormName()] = string(data)
			continue
		}
		ct, _, _ := mime.ParseMediaType(http.DetectContentType(data))
		if len(l.AllowedTypes) > 0 && !slices.Contains(l.AllowedTypes, ct) {
			return nil, nil, errs.Invalid("file %q is %s, which is not accepted", part.FileName(), ct).
				WithCode("file_type_not_allowed").WithDetail("field", part.FormName())
		}
		files = append(files, File{Field: part.FormName(), Name: baseName(part.FileName()), ContentType: ct, Data: data})
	}
	return files, fields, nil
}

// bodyError maps a read failure, keeping the body-size limit's message.
func bodyError(err error, msg string) error {
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		return errs.Invalid("request body is larger than %d bytes", tooBig.Limit).WithCode("body_too_large")
	}
	return errs.Wrap(err, errs.KindInvalid, "%s", msg)
}

// baseName strips any directory a client put in a file name.
func baseName(name string) string {
	name = strings.ReplaceAll(name, "\\", "/")
	if i := strings.LastIndex(name, "/"); i >= 0 {
		name = name[i+1:]
	}
	return name
}
