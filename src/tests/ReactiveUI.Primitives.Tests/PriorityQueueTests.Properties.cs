// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Core;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks that <see cref="PriorityQueue{T}"/> agrees with a stable sorted list.</summary>
public partial class PriorityQueueTests
{
    /// <summary>The number of distinct priorities, small so that ties are common.</summary>
    private const int KeyCount = 6;

    /// <summary>The number of distinct operations.</summary>
    private const int OperationCount = 16;

    /// <summary>The largest operation argument.</summary>
    private const int ArgumentMaximum = 40;

    /// <summary>The most operations in one run, enough to grow and shrink the backing array.</summary>
    private const int RunLengthMaximum = 200;

    /// <summary>The fewest items that force the backing array to grow past its default capacity.</summary>
    private const int GrowthMinimum = 20;

    /// <summary>The key that never appears in the queue.</summary>
    private const int AbsentKey = 99;

    /// <summary>The operations below this value add one item.</summary>
    private const int EnqueueOperations = 7;

    /// <summary>Selects EnqueueRange.</summary>
    private const int EnqueueRangeOperation = 7;

    /// <summary>Selects TryDequeue.</summary>
    private const int TryDequeueOperation = 8;

    /// <summary>Selects TryPeek.</summary>
    private const int TryPeekOperation = 9;

    /// <summary>Selects Remove of a present item.</summary>
    private const int RemoveOperation = 10;

    /// <summary>Selects Remove of an absent item.</summary>
    private const int RemoveAbsentOperation = 11;

    /// <summary>Selects DequeueSome.</summary>
    private const int DequeueSomeOperation = 12;

    /// <summary>Selects DequeueRange.</summary>
    private const int DequeueRangeOperation = 13;

    /// <summary>Generates random operations with their arguments.</summary>
    private static readonly Gen<List<(int Operation, int Argument)>> Operations =
        Gen.Select(Gen.Int[0, OperationCount - 1], Gen.Int[0, ArgumentMaximum]).List[0, RunLengthMaximum];

    /// <summary>Random sequences of every queue operation agree with a stably ordered list, and the heap property holds after each one.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Operations_WhenRandomlyInterleaved_ThenAgreeWithAStableSortedListModel() =>
        await Assert.That(static () => Operations.Sample(static operations =>
        {
            PriorityQueue<Entry> queue = new(0);
            List<Entry> model = [];
            var tag = 0;

            foreach (var (operation, argument) in operations)
            {
                if (!Apply(queue, model, operation, argument, ref tag) || queue.Count != model.Count || !queue.VerifyHeapProperty())
                {
                    return false;
                }
            }

            return queue.DequeueAll().SequenceEqual(model);
        })).ThrowsNothing();

    /// <summary>Filling the queue past its capacity and then draining it through removals keeps the heap valid and the order stable across growth and shrinking.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Remove_WhenAQueueGrowsThenShrinks_ThenKeepsTheHeapPropertyAndStableOrder() =>
        await Assert.That(static () => Gen.Select(Gen.Int[0, KeyCount].List[GrowthMinimum, RunLengthMaximum], Gen.Int[0, ArgumentMaximum].List[0, RunLengthMaximum]).Sample(static (keys, picks) =>
        {
            PriorityQueue<Entry> queue = new();
            List<Entry> model = [];
            var tag = 0;
            foreach (var key in keys)
            {
                var entry = NewEntry(key, ref tag);
                queue.Enqueue(entry);
                InsertStable(model, entry);
            }

            var ok = queue.VerifyHeapProperty();
            foreach (var pick in picks)
            {
                if (model.Count == 0)
                {
                    break;
                }

                var target = model[pick % model.Count];
                _ = model.Remove(target);
                ok &= queue.Remove(target) && queue.VerifyHeapProperty() && queue.Count == model.Count;
            }

            return ok && queue.DequeueAll().SequenceEqual(model);
        })).ThrowsNothing();

    /// <summary>Peeking or dequeuing an empty queue throws and the Try variants report failure.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task PeekAndDequeue_WhenTheQueueDrainsToEmpty_ThenThrowAndTryVariantsReturnFalse() =>
        await Assert.That(static () => Gen.Int[0, KeyCount].List[0, ArgumentMaximum].Sample(static keys =>
        {
            PriorityQueue<Entry> queue = new();
            var tag = 0;
            foreach (var key in keys)
            {
                queue.Enqueue(NewEntry(key, ref tag));
            }

            _ = queue.DequeueAll();

            return queue.Count == 0
                && !queue.TryPeek(out _)
                && !queue.TryDequeue(out _)
                && Assert.Throws<InvalidOperationException>(() => queue.Peek()) is not null
                && Assert.Throws<InvalidOperationException>(() => queue.Dequeue()) is not null
                && queue.VerifyHeapProperty();
        })).ThrowsNothing();

    /// <summary>Applies one operation to the queue and to the model and compares their results.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <param name="model">The stably ordered list that stands in for the queue.</param>
    /// <param name="operation">The operation selector.</param>
    /// <param name="argument">The operation argument.</param>
    /// <param name="tag">The next insertion tag.</param>
    /// <returns><see langword="true"/> when the queue and the model gave the same result.</returns>
    private static bool Apply(PriorityQueue<Entry> queue, List<Entry> model, int operation, int argument, ref int tag)
    {
        if (operation < EnqueueOperations)
        {
            var entry = NewEntry(argument % KeyCount, ref tag);
            queue.Enqueue(entry);
            InsertStable(model, entry);
            return true;
        }

        return operation switch
        {
            EnqueueRangeOperation => EnqueueRangeMatches(queue, model, argument, ref tag),
            TryDequeueOperation => TryDequeueMatches(queue, model),
            TryPeekOperation => TryPeekMatches(queue, model),
            RemoveOperation => RemoveMatches(queue, model, argument),
            RemoveAbsentOperation => RemoveAbsentMatches(queue),
            DequeueSomeOperation => DequeueSomeMatches(queue, model, argument),
            DequeueRangeOperation => DequeueRangeMatches(queue, model, argument),
            _ => DequeueMatches(queue, model),
        };
    }

    /// <summary>Creates an entry with the next insertion tag.</summary>
    /// <param name="key">The priority.</param>
    /// <param name="tag">The next insertion tag, advanced by one.</param>
    /// <returns>The entry.</returns>
    private static Entry NewEntry(int key, ref int tag)
    {
        Entry entry = new(key, tag);
        tag++;
        return entry;
    }

    /// <summary>Inserts an entry after every entry of the same or a lower key, which keeps ties in insertion order.</summary>
    /// <param name="model">The ordered list.</param>
    /// <param name="entry">The entry to add.</param>
    private static void InsertStable(List<Entry> model, Entry entry)
    {
        var index = model.Count;
        while (index > 0 && model[index - 1].Key > entry.Key)
        {
            index--;
        }

        model.Insert(index, entry);
    }

    /// <summary>Adds several entries in one call.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <param name="model">The model.</param>
    /// <param name="argument">Seeds the number and keys of the entries.</param>
    /// <param name="tag">The next insertion tag.</param>
    /// <returns>Always <see langword="true"/>.</returns>
    private static bool EnqueueRangeMatches(PriorityQueue<Entry> queue, List<Entry> model, int argument, ref int tag)
    {
        var entries = new Entry[argument % KeyCount];
        for (var i = 0; i < entries.Length; i++)
        {
            entries[i] = NewEntry((argument + i) % KeyCount, ref tag);
            InsertStable(model, entries[i]);
        }

        queue.EnqueueRange(entries);
        return true;
    }

    /// <summary>Removes the head with TryDequeue.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <param name="model">The model.</param>
    /// <returns><see langword="true"/> when the results agree.</returns>
    private static bool TryDequeueMatches(PriorityQueue<Entry> queue, List<Entry> model)
    {
        var found = queue.TryDequeue(out var item);
        if (model.Count == 0)
        {
            return !found;
        }

        var expected = model[0];
        model.RemoveAt(0);
        return found && item == expected;
    }

    /// <summary>Reads the head with TryPeek.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <param name="model">The model.</param>
    /// <returns><see langword="true"/> when the results agree.</returns>
    private static bool TryPeekMatches(PriorityQueue<Entry> queue, List<Entry> model)
    {
        var found = queue.TryPeek(out var item);
        return model.Count == 0 ? !found : found && item == model[0] && queue.Peek() == model[0];
    }

    /// <summary>Removes one entry from the middle of the queue.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <param name="model">The model.</param>
    /// <param name="argument">Picks which entry to remove.</param>
    /// <returns><see langword="true"/> when the results agree.</returns>
    private static bool RemoveMatches(PriorityQueue<Entry> queue, List<Entry> model, int argument)
    {
        if (model.Count == 0)
        {
            return !queue.Remove(new(0, 0));
        }

        var target = model[argument % model.Count];
        _ = model.Remove(target);
        return queue.Remove(target) && !queue.Remove(target);
    }

    /// <summary>Removes an entry that is not present.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <returns><see langword="true"/> when the queue reports nothing was removed.</returns>
    private static bool RemoveAbsentMatches(PriorityQueue<Entry> queue) => !queue.Remove(new(AbsentKey, AbsentKey));

    /// <summary>Removes a batch of entries with DequeueSome.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <param name="model">The model.</param>
    /// <param name="argument">The requested count.</param>
    /// <returns><see langword="true"/> when the results agree.</returns>
    private static bool DequeueSomeMatches(PriorityQueue<Entry> queue, List<Entry> model, int argument)
    {
        var taken = queue.DequeueSome(argument);
        var expected = model.Take(argument).ToArray();
        model.RemoveRange(0, expected.Length);
        return taken.SequenceEqual(expected);
    }

    /// <summary>Fills a buffer with DequeueRange.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <param name="model">The model.</param>
    /// <param name="argument">The buffer length.</param>
    /// <returns><see langword="true"/> when the results agree.</returns>
    private static bool DequeueRangeMatches(PriorityQueue<Entry> queue, List<Entry> model, int argument)
    {
        var buffer = new Entry[argument];
        var count = queue.DequeueRange(buffer);
        var expected = model.Take(argument).ToArray();
        model.RemoveRange(0, expected.Length);
        return count == expected.Length && buffer.Take(count).SequenceEqual(expected);
    }

    /// <summary>Removes the head with Dequeue, or checks that an empty queue throws.</summary>
    /// <param name="queue">The queue under test.</param>
    /// <param name="model">The model.</param>
    /// <returns><see langword="true"/> when the results agree.</returns>
    private static bool DequeueMatches(PriorityQueue<Entry> queue, List<Entry> model)
    {
        if (model.Count == 0)
        {
            return Assert.Throws<InvalidOperationException>(() => queue.Dequeue()) is not null;
        }

        var expected = model[0];
        model.RemoveAt(0);
        return queue.Dequeue() == expected;
    }

    /// <summary>An item ordered by key alone, with a tag that tells equal keys apart.</summary>
    /// <param name="Key">The priority.</param>
    /// <param name="Tag">The insertion number.</param>
    private readonly record struct Entry(int Key, int Tag) : IComparable<Entry>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int CompareTo(Entry other) => Key.CompareTo(other.Key);
    }
}
