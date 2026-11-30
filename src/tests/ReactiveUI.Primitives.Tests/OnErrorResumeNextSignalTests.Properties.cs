// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks cancellation during enumeration of fallback signals.</summary>
public sealed partial class OnErrorResumeNextSignalTests
{
    /// <summary>The largest array of values emitted before cancelling.</summary>
    private const int PrefixLimit = 20;

    /// <summary>Cancellation in the source iterator suppresses either terminal notification from the iterator.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CancelDuringEnumerationSuppressesTheIteratorTerminal() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[1, PrefixLimit], Gen.Bool)
            .Sample(static (values, fail) =>
            {
                using Signal<int> first = new();
                using Slot subscription = new();
                RecordingWitness<int> observer = new();
                subscription.Create(Signal.OnErrorResumeNext(CancelAfterFirst(first, subscription.Dispose, fail)).Subscribe(observer));
                foreach (var value in values)
                {
                    first.OnNext(value);
                }

                first.OnCompleted();
                return subscription.IsDisposed && observer.Values.SequenceEqual(values)
                    && observer.Completed == 0 && observer.Errors.Count == 0;
            })).ThrowsNothing();

    /// <summary>Supplies one source, cancels its subscription, then ends the iterator.</summary>
    /// <param name="first">The source to observe before cancellation.</param>
    /// <param name="cancel">Cancels the active subscription.</param>
    /// <param name="fail">Whether the iterator ends by throwing.</param>
    /// <returns>The sequence of sources.</returns>
    /// <exception cref="InvalidOperationException"><paramref name="fail"/> is true when the iterator resumes.</exception>
    private static IEnumerable<IObservable<int>> CancelAfterFirst(IObservable<int> first, Action cancel, bool fail)
    {
        yield return first;
        cancel();
        if (fail)
        {
            throw new InvalidOperationException("iterator failed after cancellation");
        }
    }
}
