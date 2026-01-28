package application

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

type Module interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

type Hook struct {
	OnBeforeStart func(ctx context.Context) error
	OnAfterStart  func(ctx context.Context) error
	OnBeforeStop  func(ctx context.Context) error
	OnAfterStop   func(ctx context.Context) error
}

type Application struct {
	modules []Module
	hooks   []Hook
	started atomic.Bool
}

func New(modules ...Module) *Application {
	return &Application{
		modules: modules,
	}
}

func (a *Application) WithModules(modules ...Module) *Application {
	if a.started.Load() {
		panic("application: cannot add modules after start")
	}

	a.modules = append(a.modules, modules...)

	return a
}

func (a *Application) WithHooks(hooks ...Hook) *Application {
	if a.started.Load() {
		panic("application: cannot add hooks after start")
	}

	a.hooks = append(a.hooks, hooks...)

	return a
}

func (a *Application) Start(ctx context.Context) error {
	pipe := pipeline{
		a.beforeStart,
		a.start,
		a.afterStart,
	}

	return pipe.run(ctx)
}

func (a *Application) Stop(ctx context.Context) error {
	pipe := pipeline{
		a.beforeStop,
		a.stop,
		a.afterStop,
	}

	return pipe.run(ctx)
}

func (a *Application) start(ctx context.Context) error {
	if !a.started.CompareAndSwap(false, true) {
		return errors.New("application: already started")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg   sync.WaitGroup
		once sync.Once
		err  error
	)

	for _, module := range a.modules {
		wg.Add(1)

		go func(module Module) {
			defer wg.Done()

			if e := module.Start(ctx); e != nil {
				once.Do(func() {
					err = e
					cancel()
				})
			}
		}(module)
	}

	wg.Wait()

	return err
}

func (a *Application) stop(ctx context.Context) error {
	var wg sync.WaitGroup

	errs := make([]error, len(a.modules))

	for i, module := range a.modules {
		wg.Add(1)

		go func(i int, module Module) {
			defer wg.Done()

			if err := module.Stop(ctx); err != nil {
				errs[i] = err
			}
		}(i, module)
	}

	wg.Wait()

	return errors.Join(errs...)
}

func (a *Application) beforeStart(ctx context.Context) error {
	for _, hook := range a.hooks {
		if hook.OnBeforeStart != nil {
			if err := hook.OnBeforeStart(ctx); err != nil {
				return err
			}
		}
	}

	return nil
}

func (a *Application) afterStart(ctx context.Context) error {
	for _, hook := range a.hooks {
		if hook.OnAfterStart != nil {
			if err := hook.OnAfterStart(ctx); err != nil {
				return err
			}
		}
	}

	return nil
}

func (a *Application) beforeStop(ctx context.Context) error {
	for _, hook := range a.hooks {
		if hook.OnBeforeStop != nil {
			if err := hook.OnBeforeStop(ctx); err != nil {
				return err
			}
		}
	}

	return nil
}

func (a *Application) afterStop(ctx context.Context) error {
	for _, hook := range a.hooks {
		if hook.OnAfterStop != nil {
			if err := hook.OnAfterStop(ctx); err != nil {
				return err
			}
		}
	}

	return nil
}

type pipeline []func(ctx context.Context) error

func (p pipeline) run(ctx context.Context) error {
	for _, fn := range p {
		if err := fn(ctx); err != nil {
			return err
		}
	}

	return nil
}
