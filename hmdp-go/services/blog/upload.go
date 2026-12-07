package main

import (
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/google/uuid"

	"hmdp/pkg/common"
	"hmdp/pkg/web"
)

var (
	allowedSuffixes = map[string]bool{"jpg": true, "jpeg": true, "png": true, "gif": true, "webp": true}
	// 只允许删除本接口生成格式的文件名：/blogs/{0-15}/{0-15}/{uuid}.{ext}
	blogImageName = regexp.MustCompile(`^/blogs/(1[0-5]|[0-9])/(1[0-5]|[0-9])/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}[.](jpg|jpeg|png|gif|webp)$`)
)

const maxUploadSize = 5 << 20

// uploadService 笔记图片上传：写共享存储（docker volume / NFS），任意副本上传、nginx 直接对外提供。
type uploadService struct {
	root string
}

func (s *uploadService) routes(rt *web.Router) {
	rt.Login("POST /upload/blog", s.upload)
	rt.Login("GET /upload/blog/delete", s.delete)
}

func (s *uploadService) upload(w http.ResponseWriter, r *http.Request) (*common.Result, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxUploadSize+(1<<20))
	file, header, err := r.FormFile("file")
	if err != nil {
		return nil, web.BadRequest("缺少文件或文件超过 5MB")
	}
	defer file.Close()
	if header.Size > maxUploadSize {
		return common.Fail("文件不能超过 5MB"), nil
	}
	suffix := ""
	if i := strings.LastIndex(header.Filename, "."); i >= 0 {
		suffix = strings.ToLower(header.Filename[i+1:])
	}
	if !allowedSuffixes[suffix] {
		return common.Fail("仅支持 jpg/jpeg/png/gif/webp 图片"), nil
	}
	name := newFileName(suffix)
	target, err := s.resolve(name)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return nil, fmt.Errorf("文件上传失败: %w", err)
	}
	out, err := os.Create(target) //nolint:gosec // G304：target 由 resolve 限定在上传根目录内，文件名为服务端生成的 uuid
	if err != nil {
		return nil, fmt.Errorf("文件上传失败: %w", err)
	}
	if _, err := io.Copy(out, file); err != nil {
		out.Close()
		os.Remove(target)
		return nil, fmt.Errorf("文件上传失败: %w", err)
	}
	if err := out.Close(); err != nil {
		return nil, fmt.Errorf("文件上传失败: %w", err)
	}
	slog.Debug("文件上传成功", "name", name)
	return common.OK(name), nil
}

func (s *uploadService) delete(_ http.ResponseWriter, r *http.Request) (*common.Result, error) {
	name := r.URL.Query().Get("name")
	if !blogImageName.MatchString(name) {
		return common.Fail("错误的文件名称"), nil
	}
	target, err := s.resolve(name)
	if err != nil {
		return nil, err
	}
	if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("文件删除失败: %w", err)
	}
	return common.OKEmpty(), nil
}

// resolve 把 /blogs/... 解析到根目录下，拒绝跳出根目录的路径。
func (s *uploadService) resolve(name string) (string, error) {
	root, err := filepath.Abs(s.root)
	if err != nil {
		return "", err
	}
	target := filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(name, "/")))
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return "", web.BadRequest("非法文件路径")
	}
	return target, nil
}

// newFileName /blogs/{d1}/{d2}/{uuid}.{ext}，两级目录按名字哈希分散。
func newFileName(suffix string) string {
	name := uuid.NewString()
	h := fnv.New32a()
	h.Write([]byte(name))
	sum := h.Sum32()
	return fmt.Sprintf("/blogs/%d/%d/%s.%s", sum&0xF, (sum>>4)&0xF, name, suffix)
}
