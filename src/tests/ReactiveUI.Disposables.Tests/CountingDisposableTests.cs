// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests the counting disposable and its target callback.</summary>
public class CountingDisposableTests
{
    /// <summary>The largest generated target and disposal count.</summary>
    private const int MaxCount = 20;

    /// <summary>The thread count for the concurrent property.</summary>
    private const int Threads = 4;

    /// <summary>The constructor rejects a target below 1 and a missing callback.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ConstructorRejectsInvalidArguments()
    {
        await Assert.That(static () => new CountingDisposable(0, static () => { })).ThrowsExactly<ArgumentOutOfRangeException>();
        await Assert.That(static () => new CountingDisposable(1, null!)).ThrowsExactly<ArgumentNullException>();
    }

    /// <summary>Without a target, disposal only counts.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CountsEveryDisposal()
    {
        CountingDisposable disposable = new();
        await Assert.That(disposable.IsDisposed).IsFalse();

        disposable.Dispose();
        disposable.Dispose();
        disposable.Dispose();

        await Assert.That(disposable.DisposeCount).IsEqualTo(Threads - 1);
        await Assert.That(disposable.IsDisposed).IsTrue();
    }

    /// <summary>For any target and disposal count, the callback runs once exactly when the count reaches the target.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CallbackRunsOnceWhenTheTargetIsReached() =>
        await Assert.That(static () => Gen.Select(Gen.Int[1, MaxCount], Gen.Int[0, MaxCount]).Sample(static (target, disposals) =>
        {
            var calls = 0;
            CountingDisposable disposable = new(target, () => calls++);
            for (var index = 0; index < disposals; index++)
            {
                disposable.Dispose();
            }

            return disposable.DisposeCount == disposals && calls == (disposals >= target ? 1 : 0);
        })).ThrowsNothing();

    /// <summary>Disposals from several threads count every call and run the callback once.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ConcurrentDisposalsRunTheCallbackOnce()
    {
        const int PerThread = 1000;
        var calls = 0;
        CountingDisposable disposable = new(Threads * PerThread, () => Interlocked.Increment(ref calls));

        await Task.WhenAll(Enumerable.Range(0, Threads).Select(_ => Task.Run(() =>
        {
            for (var index = 0; index < PerThread; index++)
            {
                disposable.Dispose();
            }
        })));

        await Assert.That(disposable.DisposeCount).IsEqualTo(Threads * PerThread);
        await Assert.That(calls).IsEqualTo(1);
    }
}
