package client

import "testing"

// TestAnnounceOutlivesChannelWait 配对时序不变量(p2p#91):
//
// 公告 TTL 必须 ≥ 信道等待窗口——发送侧 announce 若先于 joinChannel 等待窗
// 过期,后到的接收方 resolve 不到源节点,而发送侧仍在等待,配对必然失败。
// 当前 15min ≥ 10min;5min 余量同时覆盖「失败路径保留公告等 supervisor
// 重派」的设计(Send 注释:失败即注销会与重派竞态)。
//
// 负对照:把 announceTTL 改成 5*time.Minute(小于 channelJoinWait)⇒ 本用例红。
func TestAnnounceOutlivesChannelWait(t *testing.T) {
	if announceTTL < channelJoinWait {
		t.Fatalf("公告 TTL(%s) 必须 ≥ 信道等待(%s):公告先过期则接收方 resolve 落空、发送方白等,配对必然失败",
			announceTTL, channelJoinWait)
	}
}
