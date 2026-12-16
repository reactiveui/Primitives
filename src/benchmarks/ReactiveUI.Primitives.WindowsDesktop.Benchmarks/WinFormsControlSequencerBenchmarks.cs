// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using System.Windows.Forms;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Benchmarks;

/// <summary>Measures marshalling work onto a WinForms control through the coalescing sequencer, drained with the message pump.</summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class WinFormsControlSequencerBenchmarks : IDisposable
{
    /// <summary>The number of work items or values dispatched per case.</summary>
    private const int Count = 1000;

    /// <summary>The category for bursts of scheduled work.</summary>
    private const string WorkBurst = "WorkBurst";

    /// <summary>The category for values observed on the control.</summary>
    private const string ObserveOnBurst = "ObserveOnBurst";

    /// <summary>The control whose thread runs the work, with its handle created.</summary>
    private Control _control = null!;

    /// <summary>Creates the control and its window handle on the benchmark thread.</summary>
    [GlobalSetup]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void CreateControl()
    {
        _control = new();
        _ = _control.Handle;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Benchmarks posting each unit of work straight to the control.</summary>
    /// <returns>The number of work items executed.</returns>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory(WorkBurst)]
    public int ControlBeginInvokeBurst()
    {
        DispatchTally tally = new();
        Action work = tally.Increment;
        for (var i = 0; i < Count; i++)
        {
            _ = _control.BeginInvoke(work);
        }

        Application.DoEvents();
        return tally.Executions;
    }

    /// <summary>Benchmarks scheduling each unit of work through the coalescing sequencer.</summary>
    /// <returns>The number of work items executed.</returns>
    [Benchmark]
    [BenchmarkCategory(WorkBurst)]
    public int PrimitivesSequencerBurst()
    {
        ControlSequencer sequencer = new(_control);
        DispatchTally tally = new();
        for (var i = 0; i < Count; i++)
        {
            sequencer.Schedule(tally);
        }

        Application.DoEvents();
        return tally.Executions;
    }

    /// <summary>Benchmarks an observer that posts every value to the control itself.</summary>
    /// <returns>The sum of values delivered on the control.</returns>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory(ObserveOnBurst)]
    public int ControlBeginInvokeObserver()
    {
        IntSignalWitness observer = new();
        using Signal<int> source = new();
        using var subscription = source.Subscribe(new ControlPostWitness(_control, observer));
        for (var i = 0; i < Count; i++)
        {
            source.OnNext(i);
        }

        Application.DoEvents();
        return observer.Total;
    }

    /// <summary>Benchmarks observing values on the control through the sequencer.</summary>
    /// <returns>The sum of values delivered on the control.</returns>
    [Benchmark]
    [BenchmarkCategory(ObserveOnBurst)]
    public int PrimitivesSequencerObserveOn()
    {
        ControlSequencer sequencer = new(_control);
        IntSignalWitness observer = new();
        using Signal<int> source = new();
        using var subscription = source.ObserveOn(sequencer).Subscribe(observer);
        for (var i = 0; i < Count; i++)
        {
            source.OnNext(i);
        }

        Application.DoEvents();
        return observer.Total;
    }

    /// <summary>Releases the control.</summary>
    /// <param name="disposing">Whether managed resources are being released.</param>
    protected virtual void Dispose(bool disposing)
    {
        if (disposing)
        {
            _control.Dispose();
        }
    }

    /// <summary>Counts executions of dispatched work.</summary>
    private sealed class DispatchTally : IWorkItem
    {
        /// <summary>Gets the number of executions.</summary>
        public int Executions { get; private set; }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Execute() => Increment();

        /// <summary>Records one execution.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Increment() => Executions++;
    }

    /// <summary>Posts every value to a control before forwarding it.</summary>
    /// <param name="control">The control that delivers values.</param>
    /// <param name="inner">The observer receiving values on the control.</param>
    private sealed class ControlPostWitness(Control control, IObserver<int> inner) : IObserver<int>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnNext(int value) => _ = control.BeginInvoke(() => inner.OnNext(value));

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnError(Exception error) => _ = control.BeginInvoke(() => inner.OnError(error));

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnCompleted() => _ = control.BeginInvoke(inner.OnCompleted);
    }
}
