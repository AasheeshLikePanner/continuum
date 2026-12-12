package reactor

import "container/heap"

// timerHeap is an indexed min-heap of sessions keyed by NextSendAt. Each active
// session appears exactly once; removing by index avoids the unbounded stale
// entries a lazy heap would accumulate at 100K connections.
type timerHeap []*Session

func (h timerHeap) Len() int { return len(h) }

func (h timerHeap) Less(i, j int) bool {
	return h[i].State.NextSendAt < h[j].State.NextSendAt
}

func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].timerIndex = i
	h[j].timerIndex = j
}

func (h *timerHeap) Push(x any) {
	s := x.(*Session)
	s.timerIndex = len(*h)
	*h = append(*h, s)
}

func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	s := old[n-1]
	old[n-1] = nil
	s.timerIndex = -1
	*h = old[:n-1]
	return s
}

func (h *timerHeap) update(s *Session) {
	if s.timerIndex >= 0 {
		fixHeap(h, s.timerIndex)
		return
	}
	pushHeap(h, s)
}

func (h *timerHeap) remove(s *Session) {
	if s.timerIndex < 0 || s.timerIndex >= len(*h) {
		return
	}
	removeHeap(h, s.timerIndex)
}

func pushHeap(h *timerHeap, s *Session)  { heap.Push(h, s) }
func fixHeap(h *timerHeap, i int)        { heap.Fix(h, i) }
func removeHeap(h *timerHeap, i int)     { heap.Remove(h, i) }
