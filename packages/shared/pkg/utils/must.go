package utils

func Must[T any](obj T, err error) T {
	if err != nil {
		panic(err)
	}

	return obj
}

// Must0 is Must for a call that returns only an error.
func Must0(err error) {
	if err != nil {
		panic(err)
	}
}
