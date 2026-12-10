// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests for <see cref="SwapDisposable"/>, which disposes the value it held each time its inner is replaced.</summary>
public class SwapDisposableTests
{
    /// <summary>Verifies that replacement disposes the previous inner.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenInnerReplaced_ThenPreviousIsDisposed()
    {
        using SwapDisposable holder = new();
        var firstDisposed = 0;
        var secondDisposed = 0;
        holder.Disposable = new ActionDisposable(() => firstDisposed++);
        holder.Disposable = new ActionDisposable(() => secondDisposed++);

        await Assert.That(firstDisposed).IsEqualTo(1);
        await Assert.That(secondDisposed).IsEqualTo(0);
    }

    /// <summary>Verifies that the getter returns the currently-assigned inner.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenGetCurrent_ThenReturnsCurrent()
    {
        using SwapDisposable holder = new();
        ActionDisposable current = new(static () => { });

        holder.Disposable = current;

        await Assert.That(holder.Disposable).IsSameReferenceAs(current);
    }

    /// <summary>Verifies that assigning after disposal immediately disposes the incoming value.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSetAfterDispose_ThenIncomingIsDisposedImmediately()
    {
        SwapDisposable holder = new();
        holder.Dispose();
        var late = 0;

        holder.Disposable = new ActionDisposable(() => late++);

        await Assert.That(late).IsEqualTo(1);
    }

    /// <summary>Verifies <c>Dispose</c> is idempotent across repeated calls.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenDisposedTwice_ThenInnerDisposedOnce()
    {
        SwapDisposable holder = new();
        var disposed = 0;
        holder.Disposable = new ActionDisposable(() => disposed++);

        await Assert.That(holder.IsDisposed).IsFalse();

        holder.Dispose();
        holder.Dispose();

        await Assert.That(holder.IsDisposed).IsTrue();
        await Assert.That(disposed).IsEqualTo(1);
    }

    /// <summary>Verifies that assigning a new inner disposes the previous one.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSwapDisposableReplaced_ThenPreviousDisposed()
    {
        SwapDisposable holder = new();
        CountingDisposable first = new();
        CountingDisposable second = new();
        holder.Disposable = first;
        await Assert.That(holder.Disposable).IsSameReferenceAs(first);
        holder.Disposable = second;
        await Assert.That(first.DisposeCount).IsEqualTo(1);
        await Assert.That(holder.Disposable).IsSameReferenceAs(second);
        holder.Dispose();
        await Assert.That(second.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies that once disposed, subsequent assignments dispose the supplied value immediately.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSwapDisposableAfterDispose_ThenAssignmentDisposesValue()
    {
        SwapDisposable holder = new();
        holder.Dispose();
        CountingDisposable late = new();
        holder.Disposable = late;
        await Assert.That(late.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies that double-dispose is a no-op on <see cref = "SwapDisposable"/>.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenSwapDisposableDisposedTwice_ThenNoOp()
    {
        CountingDisposable inner = new();
        SwapDisposable holder = new() { Disposable = inner };
        holder.Dispose();
        holder.Dispose();
        await Assert.That(inner.DisposeCount).IsEqualTo(1);
    }
}
