package priorityqueue

import "container/heap"

// Entry holds an element stored inside a Queue along with its heap position.
type Entry[T any] struct {
	Value T
	index int
}

// Queue is a generic min-heap priority queue ordered by a caller comparator.
type Queue[T any] struct {
	impl heapImpl[T]
}

// heapImpl adapts a slice of Entry pointers to container/heap.Interface.
type heapImpl[T any] struct {
	items []*Entry[T]
	less  func(a T, b T) bool
}

// New constructs an empty Queue ordered by less.
func New[T any](less func(a T, b T) bool) *Queue[T] {
	return &Queue[T]{
		impl: heapImpl[T]{
			less: less,
		},
	}
}

// Len returns the number of items currently in the queue.
func (q *Queue[T]) Len() int {
	return len(q.impl.items)
}

// Push inserts item into the queue and returns a handle for later removal.
func (q *Queue[T]) Push(item T) *Entry[T] {
	entry := &Entry[T]{
		Value: item,
		index: -1,
	}
	heap.Push(&q.impl, entry)
	return entry
}

// Pop removes and returns the highest-priority item in the queue.
func (q *Queue[T]) Pop() (T, bool) {
	if len(q.impl.items) == 0 {
		var zero T
		return zero, false
	}
	entry := heap.Pop(&q.impl).(*Entry[T])
	return entry.Value, true
}

// Peek returns the highest-priority item without removing it.
func (q *Queue[T]) Peek() (T, bool) {
	if len(q.impl.items) == 0 {
		var zero T
		return zero, false
	}
	return q.impl.items[0].Value, true
}

// Remove deletes entry from the queue and reports whether it was present.
func (q *Queue[T]) Remove(entry *Entry[T]) bool {
	if entry.index < 0 || entry.index >= len(q.impl.items) {
		return false
	}
	if q.impl.items[entry.index] != entry {
		return false
	}
	heap.Remove(&q.impl, entry.index)
	return true
}

// Update re-establishes heap ordering after entry.Value has been modified.
func (q *Queue[T]) Update(entry *Entry[T]) {
	if entry.index < 0 || entry.index >= len(q.impl.items) {
		return
	}
	if q.impl.items[entry.index] != entry {
		return
	}
	heap.Fix(&q.impl, entry.index)
}

// Len returns the number of entries in the underlying slice.
func (h *heapImpl[T]) Len() int {
	return len(h.items)
}

// Less reports whether element i sorts before element j.
func (h *heapImpl[T]) Less(i int, j int) bool {
	return h.less(h.items[i].Value, h.items[j].Value)
}

// Swap exchanges elements i and j and updates their tracked indices.
func (h *heapImpl[T]) Swap(i int, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].index = i
	h.items[j].index = j
}

// Push appends x to the heap slice and records its index.
func (h *heapImpl[T]) Push(x any) {
	entry := x.(*Entry[T])
	entry.index = len(h.items)
	h.items = append(h.items, entry)
}

// Pop removes and returns the last entry in the heap slice.
func (h *heapImpl[T]) Pop() any {
	old := h.items
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil
	entry.index = -1
	h.items = old[:n-1]
	return entry
}
