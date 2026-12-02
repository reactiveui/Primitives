// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks for the ordering of <see cref="SequencerQueue{TAbsolute}"/>.</summary>
public sealed partial class SequencerQueueTests
{
    /// <summary>The number of distinct due times, small so that ties are common.</summary>
    private const int DueTimeCount = 8;

    /// <summary>The most items in one run.</summary>
    private const int ItemCountMaximum = 60;

    /// <summary>Generates due times in a small range.</summary>
    private static readonly Gen<List<long>> DueTimes = Gen.Long[0, DueTimeCount - 1].List[0, ItemCountMaximum];

    /// <summary>Items come out ordered by due time with insertion order kept among equal due times, whatever was removed first.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Dequeue_WhenItemsAreEnqueuedAndSomeRemoved_ThenComesOutInStableDueTimeOrder() =>
        await Assert.That(static () => Gen.Select(DueTimes, Gen.Int[0, ItemCountMaximum].List[0, ItemCountMaximum]).Sample(static (dueTimes, removals) =>
        {
            SequencerQueue<long> queue = new();
            var items = dueTimes.Select(NewItem).ToList();
            foreach (var item in items)
            {
                queue.Enqueue(item);
            }

            var remaining = items.ToList();
            foreach (var pick in removals)
            {
                if (remaining.Count == 0)
                {
                    break;
                }

                var target = remaining[pick % remaining.Count];
                _ = remaining.Remove(target);
                if (!queue.Remove(target) || queue.Remove(target))
                {
                    return false;
                }
            }

            var expected = remaining.OrderBy(static item => item.DueTime).ToList();
            var ok = queue.Count == expected.Count;
            foreach (var item in expected)
            {
                ok &= ReferenceEquals(queue.Peek(), item) && ReferenceEquals(queue.Dequeue(), item);
            }

            return ok && queue.Count == 0;
        })).ThrowsNothing();

    /// <summary>The synchronized queue skips cancelled items and always reports the earliest live item, first in first out among equal due times.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task GetNextLive_WhenItemsAreCancelled_ThenReturnsTheEarliestLiveItemInInsertionOrder() =>
        await Assert.That(static () => Gen.Select(DueTimes, Gen.Bool.List[0, ItemCountMaximum]).Sample(static (dueTimes, cancels) =>
        {
            SynchronizedSequencerQueue<long> queue = new();
            var items = dueTimes.Select(NewItem).ToList();
            foreach (var item in items)
            {
                queue.Enqueue(item);
            }

            for (var i = 0; i < items.Count; i++)
            {
                if (i < cancels.Count && cancels[i])
                {
                    items[i].Cancel();
                }
            }

            var live = items.Where(static item => !item.IsDisposed).OrderBy(static item => item.DueTime).ToList();
            var ok = true;
            foreach (var item in live)
            {
                ok &= ReferenceEquals(queue.GetNextLive(), item) && ReferenceEquals(queue.GetNextLive(), item);
                queue.Remove(item);
            }

            return ok && queue.GetNextLive() is null;
        })).ThrowsNothing();

    /// <summary>Scheduled items compare by due time only, the operators agree with the comparison, and equality stays reference equality.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ScheduledItem_WhenComparedByDueTime_ThenIsATotalPreorderWithReferenceEquality() =>
        await Assert.That(static () => Gen.Select(Gen.Long, Gen.Long, Gen.Long).Sample(static (first, second, third) =>
        {
            var a = NewItem(first);
            var b = NewItem(second);
            var c = NewItem(third);
            var ab = a.CompareTo(b);
            var antisymmetric = Math.Sign(ab) == -Math.Sign(b.CompareTo(a));
            var transitive = !(ab <= 0 && b.CompareTo(c) <= 0) || a.CompareTo(c) <= 0;
            var operators = (a < b) == (ab < 0) && (a <= b) == (ab <= 0) && (a > b) == (ab > 0) && (a >= b) == (ab >= 0);
            var duplicate = NewItem(first);
            var alias = a;

            return antisymmetric
                && transitive
                && operators
                && Math.Sign(ab) == first.CompareTo(second)
                && a.CompareTo(a) == 0
                && a.CompareTo((object)b) == ab
                && a.CompareTo(null) > 0
                && a != duplicate
                && !a.Equals(duplicate)
                && a == alias
                && a.Equals(alias)
                && a.GetHashCode() == a.GetHashCode();
        })).ThrowsNothing();

    /// <summary>Creates an item that does nothing when invoked.</summary>
    /// <param name="dueTime">The due time.</param>
    /// <returns>The item.</returns>
    private static ScheduledItem<long> NewItem(long dueTime) =>
        new(dueTime, Comparer<long>.Default, static _ => EmptyDisposable.Instance);
}
