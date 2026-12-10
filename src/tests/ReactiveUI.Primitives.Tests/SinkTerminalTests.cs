// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Direct tests for the <see cref = "SinkTerminal"/> terminal-forwarding helper.</summary>
public class SinkTerminalTests
{
    /// <summary>The value pushed through the sink under test.</summary>
    private const int Value = 7;

    /// <summary>Verifies <see cref = "SinkTerminal.Fault{TResult}(IObserver{TResult}, Exception, IDisposable)"/> forwards the error downstream and disposes the sink.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task FaultForwardsTheErrorAndDisposesTheSink()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        InvalidOperationException error = new("boom");
        SinkTerminal.Fault(observer, error, sink);
        await Assert.That(observer.Errors[0]).IsSameReferenceAs(error);
        await Assert.That(observer.Values.Count).IsEqualTo(0);
        await Assert.That(observer.Completed).IsEqualTo(0);
        await Assert.That(sink.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies <see cref = "SinkTerminal.Complete{TResult}(IObserver{TResult}, TResult, IDisposable)"/> emits the value, completes, then disposes the sink.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CompleteWithValueEmitsThenCompletesAndDisposesTheSink()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        SinkTerminal.Complete(observer, Value, sink);
        await Assert.That(observer.Values.SequenceEqual([Value])).IsTrue();
        await Assert.That(observer.Completed).IsEqualTo(1);
        await Assert.That(observer.Errors.Count).IsEqualTo(0);
        await Assert.That(sink.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies <see cref = "SinkTerminal.Complete{TResult}(IObserver{TResult}, IDisposable)"/> completes without a value, then disposes the sink.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CompleteWithoutValueCompletesAndDisposesTheSink()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        SinkTerminal.Complete(observer, sink);
        await Assert.That(observer.Values.Count).IsEqualTo(0);
        await Assert.That(observer.Completed).IsEqualTo(1);
        await Assert.That(sink.DisposeCount).IsEqualTo(1);
    }

    /// <summary>The sink is disposed even when the downstream observer throws.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task FaultStillDisposesTheSinkWhenTheObserverThrows()
    {
        CountingDisposable sink = new();
        ThrowingObserver<int> observer = new();
        _ = Assert.Throws<InvalidOperationException>(() =>
            SinkTerminal.Fault(observer, new InvalidOperationException("downstream"), sink));
        await Assert.That(sink.DisposeCount).IsEqualTo(1);
    }

    /// <summary>The latched <c>Fault</c> overload forwards the error, disposes the sink, and sets the latch when it is not yet set.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task FaultWithLatchForwardsAndSetsTheLatchWhenNotDone()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        InvalidOperationException error = new("boom");
        var done = false;
        SinkTerminal.Fault(observer, error, sink, ref done);
        await Assert.That(done).IsTrue();
        await Assert.That(observer.Errors[0]).IsSameReferenceAs(error);
        await Assert.That(sink.DisposeCount).IsEqualTo(1);
    }

    /// <summary>The latched <c>Fault</c> overload does nothing when the latch is set.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task FaultWithLatchIsNoOpWhenAlreadyDone()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        var done = true;
        SinkTerminal.Fault(observer, new InvalidOperationException("ignored"), sink, ref done);
        await Assert.That(done).IsTrue();
        await Assert.That(observer.Errors.Count).IsEqualTo(0);
        await Assert.That(sink.DisposeCount).IsEqualTo(0);
    }

    /// <summary>The latched value <c>Complete</c> overload emits, completes, disposes, and sets the latch when it is not yet set.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CompleteWithValueAndLatchEmitsAndSetsTheLatchWhenNotDone()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        var done = false;
        SinkTerminal.Complete(observer, Value, sink, ref done);
        await Assert.That(done).IsTrue();
        await Assert.That(observer.Values.SequenceEqual([Value])).IsTrue();
        await Assert.That(observer.Completed).IsEqualTo(1);
        await Assert.That(sink.DisposeCount).IsEqualTo(1);
    }

    /// <summary>The latched value <c>Complete</c> overload does nothing when the latch is set.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CompleteWithValueAndLatchIsNoOpWhenAlreadyDone()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        var done = true;
        SinkTerminal.Complete(observer, Value, sink, ref done);
        await Assert.That(observer.Values.Count).IsEqualTo(0);
        await Assert.That(observer.Completed).IsEqualTo(0);
        await Assert.That(sink.DisposeCount).IsEqualTo(0);
    }

    /// <summary>The latched valueless <c>Complete</c> overload completes, disposes, and sets the latch when it is not yet set.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CompleteWithoutValueAndLatchCompletesAndSetsTheLatchWhenNotDone()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        var done = false;
        SinkTerminal.Complete(observer, sink, ref done);
        await Assert.That(done).IsTrue();
        await Assert.That(observer.Values.Count).IsEqualTo(0);
        await Assert.That(observer.Completed).IsEqualTo(1);
        await Assert.That(sink.DisposeCount).IsEqualTo(1);
    }

    /// <summary>The latched valueless <c>Complete</c> overload does nothing when the latch is set.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CompleteWithoutValueAndLatchIsNoOpWhenAlreadyDone()
    {
        RecordingWitness<int> observer = new();
        CountingDisposable sink = new();
        var done = true;
        SinkTerminal.Complete(observer, sink, ref done);
        await Assert.That(observer.Completed).IsEqualTo(0);
        await Assert.That(sink.DisposeCount).IsEqualTo(0);
    }

    /// <summary>An observer whose <see cref = "OnError"/> throws when a fault is forwarded to it.</summary>
    /// <typeparam name = "T">The type of the observed values.</typeparam>
    private sealed class ThrowingObserver<T> : IObserver<T>
    {
        /// <summary>Does nothing.</summary>
        public void OnCompleted()
        {
        }

        /// <summary>Throws to simulate a faulting downstream observer.</summary>
        /// <param name = "error">The forwarded error (ignored).</param>
        /// <exception cref = "InvalidOperationException">Always, to simulate a faulting downstream observer.</exception>
        public void OnError(Exception error) => throw new InvalidOperationException("observer faulted");

        /// <summary>Does nothing.</summary>
        /// <param name = "value">The forwarded value (ignored).</param>
        public void OnNext(T value)
        {
        }
    }
}
