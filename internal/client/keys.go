package client

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// loadOrCreateNodeKey 加载/生成节点身份密钥（Ed25519 seed hex,0600）。
// 与 p2pd/core 的节点密钥约定一致:密钥丢失=联邦身份更换。
func loadOrCreateNodeKey(path string) (ed25519.PrivateKey, error) {
	if b, err := os.ReadFile(path); err == nil {
		seed, err := hex.DecodeString(strings.TrimSpace(string(b)))
		if err == nil && len(seed) == ed25519.SeedSize {
			return ed25519.NewKeyFromSeed(seed), nil
		}
		// 损坏按不存在处理,重新生成
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("读取节点密钥: %w", err)
	}
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("生成节点密钥: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("创建密钥目录: %w", err)
	}
	if err := os.WriteFile(path, []byte(hex.EncodeToString(priv.Seed())), 0o600); err != nil {
		return nil, fmt.Errorf("持久化节点密钥: %w", err)
	}
	return priv, nil
}

// ResolveNodeKeyPath 生效节点密钥路径（#167 身份与同步状态生命周期对齐）：
// 显式 key 最高优先；key 未给而设备表显式（devicesPath 非空或 env
// PB_P2P_DEVICES_FILE）时，key 缺省与设备表同目录——身份随状态走，
// 只持久化 devices 目录（容器/NAS 最自然做法）不再发生身份轮换；
// 两者都未给 = cache 缺省（DefaultNodeKeyPath，直传场景行为不变）。
func ResolveNodeKeyPath(nodeKeyPath, devicesPath string) string {
	if p := strings.TrimSpace(nodeKeyPath); p != "" {
		return p
	}
	if p := strings.TrimSpace(devicesPath); p != "" {
		return filepath.Join(filepath.Dir(p), "node.key")
	}
	if p := strings.TrimSpace(os.Getenv("PB_P2P_DEVICES_FILE")); p != "" {
		return filepath.Join(filepath.Dir(p), "node.key")
	}
	return DefaultNodeKeyPath()
}

// defaultNodeKeyPathReadOnly 只读路径推导（不创建目录/密钥）：与
// DefaultNodeKeyPath 的 cache 位置一致，供只读展示/状态查询用。
func defaultNodeKeyPathReadOnly() string {
	if base, err := os.UserCacheDir(); err == nil {
		return filepath.Join(base, "fcb-p2p", "node.key")
	}
	return filepath.Join(os.TempDir(), "fcb-p2p-node.key")
}

// ReadLocalNodeID 只读本机节点身份并返回 node_id（Ed25519 公钥 hex）。
// 密钥不存在/损坏返回 ("", false)，**不生成/不修改磁盘**（用于页面展示、
// 二维码短 ID；需要真正身份时用 LocalNodeID）。
func ReadLocalNodeID(nodeKeyPath string) (string, bool) {
	if nodeKeyPath == "" {
		nodeKeyPath = defaultNodeKeyPathReadOnly()
	}
	b, err := os.ReadFile(nodeKeyPath)
	if err != nil {
		return "", false
	}
	seed, err := hex.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(seed) != ed25519.SeedSize {
		return "", false
	}
	priv := ed25519.NewKeyFromSeed(seed)
	return hex.EncodeToString(priv.Public().(ed25519.PublicKey)), true
}

// LocalNodeID 加载或创建本机节点身份并返回 node_id（Ed25519 公钥 hex）。
// 供 opt-in 近场 presence 等需要稳定节点身份的常驻服务使用。
func LocalNodeID(nodeKeyPath string) (string, error) {
	if nodeKeyPath == "" {
		nodeKeyPath = DefaultNodeKeyPath()
	}
	priv, err := loadOrCreateNodeKey(nodeKeyPath)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(priv.Public().(ed25519.PublicKey)), nil
}
