// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using System.Reactive.Linq;
using System.Runtime.CompilerServices;
using System.Windows.Threading;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using PrimitivesDispatcherScheduler = ReactiveUI.Primitives.Reactive.Concurrency.DispatcherSequencer;
using RxSubject = System.Reactive.Subjects.Subject<int>;

namespace ReactiveUI.Primitives.Benchmarks;

/// <summary>Measures System.Reactive scheduling onto a WPF dispatcher, comparing the Primitives scheduler with the System.Reactive one.</summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class WpfDispatcherSchedulerBenchmarks
{
    /// <summary>The number of actions or values dispatched per case.</summary>
    private const int Count = 1000;

    /// <summary>The category for bursts of scheduled actions.</summary>
    private const string ScheduleBurst = "ScheduleBurst";

    /// <summary>The category for values observed on the dispatcher.</summary>
    private const string ObserveOnBurst = "ObserveOnBurst";

    /// <summary>Benchmarks posting each action straight to the dispatcher.</summary>
    /// <returns>The number of actions executed.</returns>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory(ScheduleBurst)]
    public int DispatcherBeginInvokeBurst()
    {
        var dispatcher = Dispatcher.CurrentDispatcher;
        ScheduleTally tally = new();
        Action work = tally.Increment;
        for (var i = 0; i < Count; i++)
        {
            _ = dispatcher.BeginInvoke(DispatcherPriority.Normal, work);
        }

        WpfDispatcherDrain.Run(dispatcher);
        return tally.Executions;
    }

    /// <summary>Benchmarks scheduling each action through the Primitives scheduler.</summary>
    /// <returns>The number of actions executed.</returns>
    [Benchmark]
    [BenchmarkCategory(ScheduleBurst)]
    public int PrimitivesSchedulerScheduleBurst()
    {
        var dispatcher = Dispatcher.CurrentDispatcher;
        PrimitivesDispatcherScheduler scheduler = new(dispatcher);
        ScheduleTally tally = new();
        for (var i = 0; i < Count; i++)
        {
            _ = scheduler.Schedule(tally, static (_, state) =>
            {
                state.Increment();
                return Disposable.Empty;
            });
        }

        WpfDispatcherDrain.Run(dispatcher);
        return tally.Executions;
    }

    /// <summary>Benchmarks scheduling each action through the System.Reactive dispatcher scheduler.</summary>
    /// <returns>The number of actions executed.</returns>
    [Benchmark]
    [BenchmarkCategory(ScheduleBurst)]
    public int SystemReactiveSchedulerScheduleBurst()
    {
        var dispatcher = Dispatcher.CurrentDispatcher;
        DispatcherScheduler scheduler = new(dispatcher, DispatcherPriority.Normal);
        ScheduleTally tally = new();
        for (var i = 0; i < Count; i++)
        {
            _ = scheduler.Schedule(tally, static (_, state) =>
            {
                state.Increment();
                return Disposable.Empty;
            });
        }

        WpfDispatcherDrain.Run(dispatcher);
        return tally.Executions;
    }

    /// <summary>Benchmarks an observer that posts every value to the dispatcher itself.</summary>
    /// <returns>The sum of values delivered on the dispatcher.</returns>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory(ObserveOnBurst)]
    public int DispatcherBeginInvokeObserver()
    {
        var dispatcher = Dispatcher.CurrentDispatcher;
        IntSignalWitness observer = new();
        using RxSubject source = new();
        using var subscription = source.Subscribe(new DispatcherPostWitness(dispatcher, observer));
        for (var i = 0; i < Count; i++)
        {
            source.OnNext(i);
        }

        WpfDispatcherDrain.Run(dispatcher);
        return observer.Total;
    }

    /// <summary>Benchmarks observing values on the dispatcher through the Primitives scheduler.</summary>
    /// <returns>The sum of values delivered on the dispatcher.</returns>
    [Benchmark]
    [BenchmarkCategory(ObserveOnBurst)]
    public int PrimitivesSchedulerObserveOn()
    {
        var dispatcher = Dispatcher.CurrentDispatcher;
        PrimitivesDispatcherScheduler scheduler = new(dispatcher);
        IntSignalWitness observer = new();
        using RxSubject source = new();
        using var subscription = source.ObserveOn(scheduler).Subscribe(observer);
        for (var i = 0; i < Count; i++)
        {
            source.OnNext(i);
        }

        WpfDispatcherDrain.Run(dispatcher);
        return observer.Total;
    }

    /// <summary>Benchmarks observing values on the dispatcher through the System.Reactive dispatcher scheduler.</summary>
    /// <returns>The sum of values delivered on the dispatcher.</returns>
    [Benchmark]
    [BenchmarkCategory(ObserveOnBurst)]
    public int SystemReactiveSchedulerObserveOn()
    {
        var dispatcher = Dispatcher.CurrentDispatcher;
        DispatcherScheduler scheduler = new(dispatcher, DispatcherPriority.Normal);
        IntSignalWitness observer = new();
        using RxSubject source = new();
        using var subscription = source.ObserveOn(scheduler).Subscribe(observer);
        for (var i = 0; i < Count; i++)
        {
            source.OnNext(i);
        }

        WpfDispatcherDrain.Run(dispatcher);
        return observer.Total;
    }

    /// <summary>Counts executed actions.</summary>
    private sealed class ScheduleTally
    {
        /// <summary>Gets the number of executions.</summary>
        public int Executions { get; private set; }

        /// <summary>Records one execution.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Increment() => Executions++;
    }

    /// <summary>Posts every value to a dispatcher before forwarding it.</summary>
    /// <param name="dispatcher">The dispatcher that delivers values.</param>
    /// <param name="inner">The observer receiving values on the dispatcher.</param>
    private sealed class DispatcherPostWitness(Dispatcher dispatcher, IObserver<int> inner) : IObserver<int>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnNext(int value) =>
            _ = dispatcher.BeginInvoke(DispatcherPriority.Normal, () => inner.OnNext(value));

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnError(Exception error) =>
            _ = dispatcher.BeginInvoke(DispatcherPriority.Normal, () => inner.OnError(error));

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnCompleted() =>
            _ = dispatcher.BeginInvoke(DispatcherPriority.Normal, inner.OnCompleted);
    }
}
