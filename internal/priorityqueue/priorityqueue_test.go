package priorityqueue_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/uthereal/quotapool-go/internal/priorityqueue"
)

func TestQueuePushPopOrder(t *testing.T) {
	q := priorityqueue.New(func(a int, b int) bool {
		return a < b
	})

	_, ok := q.Peek()
	assert.False(t, ok)
	_, ok = q.Pop()
	assert.False(t, ok)

	for _, v := range []int{5, 1, 4, 2, 3} {
		q.Push(v)
	}
	require.Equal(t, 5, q.Len())

	top, ok := q.Peek()
	require.True(t, ok)
	assert.Equal(t, 1, top)

	var got []int
	for q.Len() > 0 {
		v, popped := q.Pop()
		require.True(t, popped)
		got = append(got, v)
	}
	assert.Equal(t, []int{1, 2, 3, 4, 5}, got)
}

func TestQueueRemoveAndUpdate(t *testing.T) {
	q := priorityqueue.New(func(a int, b int) bool {
		return a < b
	})

	e1 := q.Push(10)
	e2 := q.Push(20)
	e3 := q.Push(5)

	assert.True(t, q.Remove(e2))
	assert.False(t, q.Remove(e2))
	require.Equal(t, 2, q.Len())

	e1.Value = 1
	q.Update(e1)

	v, ok := q.Pop()
	require.True(t, ok)
	assert.Equal(t, 1, v)

	v, ok = q.Pop()
	require.True(t, ok)
	assert.Equal(t, 5, v)

	assert.False(t, q.Remove(e3))
}
