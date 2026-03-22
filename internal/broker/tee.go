package broker

import "context"

// Tee splits one input channel into two identical output channels.
// Both outputs receive every item. Uses unbuffered channels as synchronization points.
func Tee[T any](ctx context.Context, in <-chan T) (<-chan T, <-chan T) {
	out1 := make(chan T)
	out2 := make(chan T)

	go func() {
		defer close(out1)
		defer close(out2)
		for item := range in {
			// Send to both outputs. Use local vars to nil-out after send
			// to avoid sending twice if one blocks.
			o1, o2 := out1, out2
			for range 2 {
				select {
				case o1 <- item:
					o1 = nil // already sent to out1, disable this case
				case o2 <- item:
					o2 = nil
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out1, out2
}
