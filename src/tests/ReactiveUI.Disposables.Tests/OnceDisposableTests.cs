// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests repeated disposal of a single-assignment holder.</summary>
public class OnceDisposableTests
{
    /// <summary>The terminal marker tolerates repeated disposal without releasing the resource again.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Dispose_Repeated_ReleasesAssignedResourceOnce()
    {
        int[] counts = [0];
        OnceDisposable holder = new() { Disposable = Scope.Create(counts, static state => state[0]++) };

        holder.Dispose();
        holder.Dispose();

        await Assert.That(counts[0]).IsEqualTo(1);
        await Assert.That(holder.IsDisposed).IsTrue();
        await Assert.That(holder.Disposable).IsNull();
    }

    /// <summary>Assigning nothing after disposal is ignored.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Disposable_AssignNullAfterDispose_IsIgnored()
    {
        OnceDisposable holder = new();
        holder.Dispose();

        holder.Disposable = null;

        await Assert.That(holder.IsDisposed).IsTrue();
        await Assert.That(holder.Disposable).IsNull();
    }

    /// <summary>Verifies single-assignment succeeds and <see cref = "OnceDisposable.IsAssigned"/> reflects state.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnceDisposableAssignedOnce_ThenIsAssignedTrueAndDisposed()
    {
        OnceDisposable holder = new();
        CountingDisposable inner = new();
        await Assert.That(holder.IsAssigned).IsFalse();
        await Assert.That(holder.IsDisposed).IsFalse();
        holder.Disposable = inner;
        await Assert.That(holder.IsAssigned).IsTrue();
        await Assert.That(holder.Disposable).IsSameReferenceAs(inner);
        holder.Dispose();
        await Assert.That(holder.IsDisposed).IsTrue();
        await Assert.That(inner.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Verifies that a second non-null assignment throws.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnceDisposableAssignedTwice_ThenThrows()
    {
        OnceDisposable holder = new() { Disposable = new CountingDisposable() };
        var ex = Assert.Throws<InvalidOperationException>(() => holder.Disposable = new CountingDisposable());
        await Assert.That(ex).IsNotNull();
    }

    /// <summary>Verifies assigning <see cref="EmptyDisposable.Instance"/> does not mark disposed and does not drop a later real assignment.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnceDisposableAssignedEmptyDisposable_ThenNotDisposedAndLaterRealAssignmentNotDropped()
    {
        OnceDisposable holder = new();
        holder.Disposable = EmptyDisposable.Instance;

        await Assert.That(holder.IsDisposed).IsFalse();
        await Assert.That(holder.Disposable).IsSameReferenceAs(EmptyDisposable.Instance);

        CountingDisposable late = new();
        var ex = Assert.Throws<InvalidOperationException>(() => holder.Disposable = late);
        await Assert.That(ex).IsNotNull();
        await Assert.That(late.DisposeCount).IsEqualTo(0);
    }

    /// <summary>Verifies that assigning after dispose disposes the supplied value and reports null via the getter.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnceDisposableAfterDispose_ThenAssignmentDisposesValueAndGetterReportsNull()
    {
        OnceDisposable holder = new();
        holder.Dispose();
        CountingDisposable late = new();
        holder.Disposable = late;
        await Assert.That(late.DisposeCount).IsEqualTo(1);
        await Assert.That(holder.Disposable).IsNull();
    }

    /// <summary>Verifies that disposing without ever assigning is a no-op.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenOnceDisposableDisposedUnassigned_ThenNoOp()
    {
        OnceDisposable holder = new();
        holder.Dispose();
        await Assert.That(holder.Disposable).IsNull();
    }
}
