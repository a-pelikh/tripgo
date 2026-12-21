package positions

import "bytes"

// Первой выдаётся поездка, по которой дольше всего нет координат.
type taskHeap []Task

func compare(a, b Task) int {
	if order := a.SilentSince.Compare(b.SilentSince); order != 0 {
		return order
	}
	return bytes.Compare(a.ID[:], b.ID[:])
}

func (h taskHeap) Len() int           { return len(h) }
func (h taskHeap) Less(i, j int) bool { return compare(h[i], h[j]) < 0 }
func (h taskHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *taskHeap) Push(value any)    { *h = append(*h, value.(Task)) }

func (h *taskHeap) Pop() any {
	items := *h
	last := len(items) - 1
	task := items[last]
	items[last] = Task{}
	*h = items[:last]
	return task
}
