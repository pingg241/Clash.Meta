package listener

import (
	"errors"
	"fmt"
)

type listenerCloser interface {
	Close() error
}

func replaceListener[T listenerCloser](
	old T,
	hasOld bool,
	create func() (T, error),
	clear func(),
	publish func(T),
) error {
	candidate, prepareErr := create()
	if prepareErr != nil {
		if !hasOld {
			return prepareErr
		}
		closeErr := old.Close()
		clear()
		if closeErr != nil {
			return errors.Join(prepareErr, fmt.Errorf("close existing listener: %w", closeErr))
		}
		candidate, handoffErr := create()
		if handoffErr != nil {
			return errors.Join(
				fmt.Errorf("pre-create listener: %w", prepareErr),
				fmt.Errorf("create listener after handoff: %w", handoffErr),
			)
		}
		publish(candidate)
		return nil
	}

	if hasOld {
		closeErr := old.Close()
		clear()
		if closeErr != nil {
			return errors.Join(
				fmt.Errorf("close existing listener: %w", closeErr),
				candidate.Close(),
			)
		}
	}
	publish(candidate)
	return nil
}

func replaceListenerPair[T listenerCloser, U listenerCloser](
	oldFirst T,
	hasOldFirst bool,
	oldSecond U,
	hasOldSecond bool,
	create func() (T, U, error),
	clear func(),
	publish func(T, U),
) error {
	closeOld := func() error {
		var err error
		if hasOldFirst {
			err = errors.Join(err, oldFirst.Close())
		}
		if hasOldSecond {
			err = errors.Join(err, oldSecond.Close())
		}
		clear()
		return err
	}
	closeCandidate := func(first T, second U) error {
		return errors.Join(first.Close(), second.Close())
	}

	first, second, prepareErr := create()
	if prepareErr != nil {
		if !hasOldFirst && !hasOldSecond {
			return prepareErr
		}
		if closeErr := closeOld(); closeErr != nil {
			return errors.Join(prepareErr, fmt.Errorf("close existing listener pair: %w", closeErr))
		}
		first, second, handoffErr := create()
		if handoffErr != nil {
			return errors.Join(
				fmt.Errorf("pre-create listener pair: %w", prepareErr),
				fmt.Errorf("create listener pair after handoff: %w", handoffErr),
			)
		}
		publish(first, second)
		return nil
	}

	if hasOldFirst || hasOldSecond {
		if closeErr := closeOld(); closeErr != nil {
			return errors.Join(
				fmt.Errorf("close existing listener pair: %w", closeErr),
				closeCandidate(first, second),
			)
		}
	}
	publish(first, second)
	return nil
}
