// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests for <see cref="MutableDisposable"/>, whose inner can be replaced without disposing the value it held.</summary>
public class MutableDisposableTests
{
    /// <summary>Verifies replacement leaves the previous inner alone.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenInnerReplaced_ThenPreviousIsNotDisposed()
    {
        using MutableDisposable holder = new();
        var firstDisposed = 0;
        var secondDisposed = 0;
        ActionDisposable first = new(() => firstDisposed++);
        ActionDisposable second = new(() => secondDisposed++);

        holder.Disposable = first;
        holder.Disposable = second;

        await Assert.That(firstDisposed).IsEqualTo(0);
        await Assert.That(holder.Disposable).IsSameReferenceAs(second);
        await Assert.That(secondDisposed).IsEqualTo(0);
    }

    /// <summary>Verifies that assigning after disposal immediately disposes the incoming value.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSetAfterDispose_ThenIncomingIsDisposedImmediately()
    {
        MutableDisposable holder = new();
        holder.Dispose();
        var late = 0;

        holder.Disposable = new ActionDisposable(() => late++);

        await Assert.That(late).IsEqualTo(1);
    }

    /// <summary>Verifies that assigning <see langword="null"/> after disposal is a no-op.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSetNullAfterDispose_ThenNoThrow()
    {
        MutableDisposable holder = new();
        holder.Dispose();

        holder.Disposable = null;

        await Assert.That(holder.Disposable).IsNull();
    }

    /// <summary>Verifies <c>Dispose</c> disposes the inner and is idempotent across repeated calls.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenDisposedTwice_ThenInnerDisposedOnce()
    {
        MutableDisposable holder = new();
        var disposed = 0;
        holder.Disposable = new ActionDisposable(() => disposed++);

        await Assert.That(holder.IsDisposed).IsFalse();

        holder.Dispose();
        holder.Dispose();

        await Assert.That(holder.IsDisposed).IsTrue();
        await Assert.That(disposed).IsEqualTo(1);
    }

    /// <summary>Verifies that <see cref = "MutableDisposable"/> replacement does NOT dispose the previous inner.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenMutableDisposableReplaced_ThenPreviousNotDisposed()
    {
        MutableDisposable holder = new();
        CountingDisposable first = new();
        CountingDisposable second = new();
        holder.Disposable = first;
        holder.Disposable = second;
        await Assert.That(first.DisposeCount).IsEqualTo(0);
        holder.Dispose();
        await Assert.That(second.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies that assigning after dispose immediately disposes the value.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenMutableDisposableAfterDispose_ThenAssignmentDisposesValue()
    {
        MutableDisposable holder = new();
        holder.Dispose();
        CountingDisposable late = new();
        holder.Disposable = late;
        await Assert.That(late.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies that <see cref = "MutableDisposable"/> double-dispose is a no-op.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenMutableDisposableDisposedTwice_ThenNoOp()
    {
        CountingDisposable inner = new();
        MutableDisposable holder = new() { Disposable = inner };
        holder.Dispose();
        holder.Dispose();
        await Assert.That(inner.DisposeCount).IsEqualTo(1);
    }
}
