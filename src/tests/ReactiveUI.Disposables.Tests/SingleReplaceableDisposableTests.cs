// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests replacement ownership when an observed slot changes.</summary>
public class SingleReplaceableDisposableTests
{
    /// <summary>The action runs once on disposal, and a later rejected assignment does not run it again.</summary>
    private const int DisposeAndAssignmentCallbacks = 1;

    /// <summary>A stale replacement leaves both the current and incoming resources untouched.</summary>
    /// <param name="initiallyEmpty">True when the original slot is empty.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TryCreate_StaleObservation_RetriesWithoutReleasingUnownedValues(bool initiallyEmpty)
    {
        CountingDisposable initial = new();
        CountingDisposable competing = new();
        CountingDisposable incoming = new();
        IDisposable? observed = initiallyEmpty ? null : initial;
        SingleReplaceableDisposable slot = initiallyEmpty ? new() : new(initial);
        slot.Create(competing);

        await Assert.That(slot.TryCreate(observed, incoming)).IsFalse();
        await Assert.That(initial.DisposeCount).IsEqualTo(initiallyEmpty ? 0 : 1);
        await Assert.That(competing.DisposeCount).IsEqualTo(0);
        await Assert.That(incoming.DisposeCount).IsEqualTo(0);

        await Assert.That(slot.TryCreate(competing, incoming)).IsTrue();
        await Assert.That(competing.DisposeCount).IsEqualTo(1);
        await Assert.That(incoming.DisposeCount).IsEqualTo(0);
        slot.Dispose();
        await Assert.That(incoming.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Disposal between observation and assignment rejects publication and releases the later assignment.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TryCreate_DisposedAfterObservation_DoesNotPublishIncomingValue()
    {
        CountingDisposable initial = new();
        CountingDisposable incoming = new();
        var callbacks = 0;
        SingleReplaceableDisposable slot = new(initial, () => callbacks++);
        slot.Dispose();

        await Assert.That(slot.TryCreate(initial, incoming)).IsFalse();
        await Assert.That(initial.DisposeCount).IsEqualTo(1);
        await Assert.That(incoming.DisposeCount).IsEqualTo(0);

        slot.Create(incoming);

        await Assert.That(slot.IsDisposed).IsTrue();
        await Assert.That(incoming.DisposeCount).IsEqualTo(1);
        await Assert.That(callbacks).IsEqualTo(DisposeAndAssignmentCallbacks);
    }

    /// <summary>A value assigned to a disposed slot without an action is disposed immediately.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Create_AfterDisposeWithoutAction_DisposesIncomingValue()
    {
        CountingDisposable incoming = new();
        SingleReplaceableDisposable slot = new();
        slot.Dispose();

        slot.Create(incoming);

        await Assert.That(incoming.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Repeated assignments after disposal never run the action more than the single disposal did.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Create_RepeatedAfterDispose_RunsTheActionOnce()
    {
        var callbacks = 0;
        CountingDisposable first = new();
        CountingDisposable second = new();
        SingleReplaceableDisposable slot = new(() => callbacks++);

        slot.Dispose();
        slot.Create(first);
        slot.Create(second);

        await Assert.That(callbacks).IsEqualTo(1);
        await Assert.That(first.DisposeCount).IsEqualTo(1);
        await Assert.That(second.DisposeCount).IsEqualTo(1);
    }

    /// <summary>
    /// Starting from a stale slot value, the replacement loop rereads the slot, installs the incoming value and disposes
    /// only the value it displaced.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CreateFrom_StaleObservation_RereadsAndReplacesTheCurrentValue()
    {
        CountingDisposable stale = new();
        CountingDisposable current = new();
        CountingDisposable incoming = new();
        SingleReplaceableDisposable slot = new(stale);
        slot.Create(current);

        slot.CreateFrom(stale, incoming);

        await Assert.That(stale.DisposeCount).IsEqualTo(1);
        await Assert.That(current.DisposeCount).IsEqualTo(1);
        await Assert.That(incoming.DisposeCount).IsEqualTo(0);
        slot.Dispose();
        await Assert.That(incoming.DisposeCount).IsEqualTo(1);
    }
}
