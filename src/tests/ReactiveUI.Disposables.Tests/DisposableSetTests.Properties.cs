// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections;
using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Property-based checks that the disposable containers agree with a multiset model.</summary>
public partial class DisposableSetTests
{
    /// <summary>The number of distinct disposables in the pool, small so that duplicates are common.</summary>
    private const int PoolSize = 5;

    /// <summary>The number of distinct operations.</summary>
    private const int OperationCount = 15;

    /// <summary>The most operations in one run, enough to fill and reuse the inline slots and the overflow.</summary>
    private const int RunLengthMaximum = 60;

    /// <summary>The operations below this value add a disposable.</summary>
    private const int AddOperations = 7;

    /// <summary>The operations below this value, from the add boundary, remove a disposable.</summary>
    private const int RemoveOperationsEnd = 10;

    /// <summary>Selects Contains.</summary>
    private const int ContainsOperation = 10;

    /// <summary>Selects Clear.</summary>
    private const int ClearOperation = 11;

    /// <summary>Selects CopyTo.</summary>
    private const int CopyToOperation = 12;

    /// <summary>Selects enumeration.</summary>
    private const int EnumerateOperation = 13;

    /// <summary>The most untouched elements generated around the copied range.</summary>
    private const int CopySlackMaximum = 3;

    /// <summary>The number of disposables the concurrent checks add.</summary>
    private const int ConcurrentItems = 40;

    /// <summary>Generates random operations on pool members.</summary>
    private static readonly Gen<List<(int Operation, int Item)>> Scripts =
        Gen.Select(Gen.Int[0, OperationCount - 1], Gen.Int[0, PoolSize - 1]).List[0, RunLengthMaximum];

    /// <summary>A bare set agrees with the multiset model, including slot reuse after overflow.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task DisposableSet_WhenRandomlyOperatedOn_ThenAgreesWithAMultisetModel() =>
        await Assert.That(static () => Scripts.Sample(static script =>
        {
            SetAdapter set = new();

            return Matches(script, set, set, static adapter => ((SetAdapter)adapter).IsDisposed);
        })).ThrowsNothing();

    /// <summary>A pocket agrees with the multiset model.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Pocket_WhenRandomlyOperatedOn_ThenAgreesWithAMultisetModel() =>
        await Assert.That(static () => Scripts.Sample(static script =>
        {
            Pocket pocket = new();

            return Matches(script, pocket, pocket, static member => ((Pocket)member).IsDisposed);
        })).ThrowsNothing();

    /// <summary>A multiple disposable agrees with the multiset model.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task MultipleDisposable_WhenRandomlyOperatedOn_ThenAgreesWithAMultisetModel() =>
        await Assert.That(static () => Scripts.Sample(static script =>
        {
            MultipleDisposable disposables = new();

            return Matches(script, disposables, disposables, static member => ((MultipleDisposable)member).IsDisposed);
        })).ThrowsNothing();

    /// <summary>CopyTo refuses a null array and a negative index.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CopyTo_WhenGivenBadArguments_ThenThrows() =>
        await Assert.That(static () => Gen.Int[int.MinValue, -1].Sample(static index =>
        {
            Pocket pocket = new(new TrackedDisposable(0), new TrackedDisposable(1));
            var array = new IDisposable[PoolSize];

            return Assert.Throws<ArgumentOutOfRangeException>(() => pocket.CopyTo(array, index)) is not null
                && Assert.Throws<ArgumentNullException>(() => pocket.CopyTo(null!, 0)) is not null;
        })).ThrowsNothing();

    /// <summary>Items added from several threads while the set is disposed are each disposed exactly once.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Dispose_WhenAddsRaceWithIt_ThenEveryItemIsDisposedExactlyOnce() =>
        await Assert.That(static () => Gen.Int[0, ConcurrentItems].Sample(static disposeAfter =>
        {
            Pocket pocket = new();
            var items = Enumerable.Range(0, ConcurrentItems).Select(static index => new TrackedDisposable(index)).ToArray();

            Parallel.Invoke(
                () =>
                {
                    for (var i = 0; i < items.Length; i++)
                    {
                        pocket.Add(items[i]);
                        if (i == disposeAfter)
                        {
                            pocket.Dispose();
                        }
                    }
                },
                pocket.Dispose);
            pocket.Dispose();

            return Array.TrueForAll(items, static item => item.Disposals == 1) && pocket.Count == 0 && pocket.IsDisposed;
        })).ThrowsNothing();

    /// <summary>Runs a script against a collection and a model and compares them after every step.</summary>
    /// <param name="script">The operations.</param>
    /// <param name="collection">The collection under test.</param>
    /// <param name="disposable">The same collection as a disposable.</param>
    /// <param name="isDisposed">Reads the disposed flag.</param>
    /// <returns><see langword="true"/> when every step agreed with the model.</returns>
    private static bool Matches(List<(int Operation, int Item)> script, ICollection<IDisposable> collection, IDisposable disposable, Func<object, bool> isDisposed)
    {
        CollectionModel model = new(collection, disposable, isDisposed);

        return script.TrueForAll(step => model.Apply(step.Operation, step.Item));
    }

    /// <summary>A disposable that counts how often it is disposed.</summary>
    /// <param name="id">The pool identity.</param>
    private sealed class TrackedDisposable(int id) : IDisposable
    {
        /// <summary>The number of times the instance was disposed.</summary>
        private int _disposals;

        /// <summary>Gets the pool identity.</summary>
        public int Id { get; } = id;

        /// <summary>Gets how often the instance was disposed.</summary>
        public int Disposals => Volatile.Read(ref _disposals);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => Interlocked.Increment(ref _disposals);
    }

    /// <summary>A multiset model of a disposable collection that is run in step with the real one.</summary>
    /// <param name="collection">The collection under test.</param>
    /// <param name="disposable">The same collection as a disposable.</param>
    /// <param name="isDisposed">Reads the disposed flag.</param>
    private sealed class CollectionModel(ICollection<IDisposable> collection, IDisposable disposable, Func<object, bool> isDisposed)
    {
        /// <summary>The disposables operations are drawn from.</summary>
        private readonly TrackedDisposable[] _pool = Enumerable.Range(0, PoolSize).Select(static index => new TrackedDisposable(index)).ToArray();

        /// <summary>How often each pool member should have been disposed.</summary>
        private readonly int[] _expectedDisposals = new int[PoolSize];

        /// <summary>The pool members the collection should hold, with duplicates.</summary>
        private readonly List<int> _held = [];

        /// <summary>Whether the collection has been disposed.</summary>
        private bool _disposed;

        /// <summary>Applies one operation to the collection and the model and checks they still agree.</summary>
        /// <param name="operation">The operation selector.</param>
        /// <param name="item">The pool member the operation uses.</param>
        /// <returns><see langword="true"/> when the collection agrees with the model.</returns>
        public bool Apply(int operation, int item)
        {
            var stepOk = operation switch
            {
                < AddOperations => AddItem(item),
                < RemoveOperationsEnd => RemoveItem(item),
                ContainsOperation => collection.Contains(_pool[item]) == (!_disposed && _held.Contains(item)),
                ClearOperation => ClearAll(),
                CopyToOperation => CopiesSnapshot(item),
                EnumerateOperation => true,
                _ => DisposeAll(),
            };

            return stepOk && IsConsistent();
        }

        /// <summary>Adds a pool member.</summary>
        /// <param name="item">The pool member.</param>
        /// <returns>Always <see langword="true"/>.</returns>
        private bool AddItem(int item)
        {
            collection.Add(_pool[item]);
            if (_disposed)
            {
                _expectedDisposals[item]++;
            }
            else
            {
                _held.Add(item);
            }

            return true;
        }

        /// <summary>Removes a pool member.</summary>
        /// <param name="item">The pool member.</param>
        /// <returns><see langword="true"/> when the collection reported the model's result.</returns>
        private bool RemoveItem(int item)
        {
            var removed = collection.Remove(_pool[item]);
            var expected = !_disposed && _held.Remove(item);
            if (expected)
            {
                _expectedDisposals[item]++;
            }

            return removed == expected;
        }

        /// <summary>Clears the collection, which disposes what it held but still accepts new items.</summary>
        /// <returns>Always <see langword="true"/>.</returns>
        private bool ClearAll()
        {
            collection.Clear();
            ReleaseHeld();
            return true;
        }

        /// <summary>Disposes the collection.</summary>
        /// <returns>Always <see langword="true"/>.</returns>
        private bool DisposeAll()
        {
            disposable.Dispose();
            ReleaseHeld();
            _disposed = true;
            return true;
        }

        /// <summary>Moves every held item to the disposed tally.</summary>
        private void ReleaseHeld()
        {
            foreach (var id in _held)
            {
                _expectedDisposals[id]++;
            }

            _held.Clear();
        }

        /// <summary>Checks that CopyTo writes exactly the held items at the requested index and nothing elsewhere.</summary>
        /// <param name="slack">Seeds the number of untouched elements before the copy.</param>
        /// <returns><see langword="true"/> when the copy matches the model.</returns>
        private bool CopiesSnapshot(int slack)
        {
            var index = slack % (CopySlackMaximum + 1);
            var array = new IDisposable[index + _held.Count + CopySlackMaximum];
            collection.CopyTo(array, index);

            return array.Skip(index).Take(_held.Count).Select(static member => ((TrackedDisposable)member).Id).Order().SequenceEqual(_held.Order())
                && array.Take(index).All(static member => member is null)
                && array.Skip(index + _held.Count).All(static member => member is null);
        }

        /// <summary>Checks the count, the disposed flag, the disposal tallies and the enumerated members.</summary>
        /// <returns><see langword="true"/> when all of them match the model.</returns>
        private bool IsConsistent() =>
            collection.Count == _held.Count
            && isDisposed(collection) == _disposed
            && _pool.Select(static member => member.Disposals).SequenceEqual(_expectedDisposals)
            && collection.Select(static member => ((TrackedDisposable)member).Id).Order().SequenceEqual(_held.Order());
    }

    /// <summary>Wraps the struct <see cref="DisposableSet"/> as a collection.</summary>
    private sealed class SetAdapter : ICollection<IDisposable>, IDisposable
    {
        /// <summary>The set under test, mutated in place.</summary>
        private DisposableSet _set;

        /// <inheritdoc/>
        public int Count => _set.Count;

        /// <inheritdoc/>
        public bool IsReadOnly => false;

        /// <summary>Gets a value indicating whether the set has been disposed.</summary>
        public bool IsDisposed => _set.IsDisposed;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Add(IDisposable item) => _set.Add(item);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Clear() => _set.Clear();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Contains(IDisposable item) => _set.Contains(item);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void CopyTo(IDisposable[] array, int arrayIndex) => _set.CopyTo(array, arrayIndex);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Remove(IDisposable item) => _set.Remove(item);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IEnumerator<IDisposable> GetEnumerator() => _set.Snapshot().GetEnumerator();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => _set.Dispose();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
