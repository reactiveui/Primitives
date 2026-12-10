// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks of collecting an async-enumerable-backed signal into an array.</summary>
public class CollectArraySignalTests
{
    /// <summary>The longest generated stream; past the initial buffer of 16 so the array grows.</summary>
    private const int InputLimit = 40;

    /// <summary>
    /// The collected array equals the source values, a fault mid-stream surfaces as that fault, and the enumerator
    /// is disposed exactly once whether disposal finishes at once or later.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task CollectArrayAsyncMatchesTheSourceAndDisposesOnce() =>
        Gen.Select(Gen.Int.Array[0, InputLimit], Gen.Int[-1, InputLimit], Gen.Bool, Gen.Bool)
            .SampleAsync(static async (values, faultAt, yieldOnMove, yieldOnDispose) =>
            {
                var faults = faultAt >= 0 && faultAt < values.Length;
                ScriptedAsyncEnumerable source = new(values, faults ? faultAt : -1, yieldOnMove, yieldOnDispose);
                Exception? caught = null;
                int[]? collected = null;
                try
                {
                    collected = await Signal.FromAsyncEnumerable(source).CollectArrayAsync();
                }
                catch (InvalidOperationException ex)
                {
                    caught = ex;
                }

                await Assert.That(source.DisposeCount).IsEqualTo(1);
                if (faults)
                {
                    await Assert.That(caught).IsNotNull();
                    return;
                }

                await Assert.That(caught).IsNull();
                await Assert.That(collected!.SequenceEqual(values)).IsTrue();
            });

    /// <summary>An async enumerable whose moves, fault and disposal timing the test controls.</summary>
    /// <param name="values">The values to produce.</param>
    /// <param name="faultAt">The index whose move throws, or -1 for no fault.</param>
    /// <param name="yieldOnMove">Whether each move finishes asynchronously.</param>
    /// <param name="yieldOnDispose">Whether disposal finishes asynchronously.</param>
    private sealed class ScriptedAsyncEnumerable(int[] values, int faultAt, bool yieldOnMove, bool yieldOnDispose) : IAsyncEnumerable<int>
    {
        /// <summary>The values to produce.</summary>
        private readonly int[] _values = values;

        /// <summary>The index whose move throws, or -1.</summary>
        private readonly int _faultAt = faultAt;

        /// <summary>Whether each move finishes asynchronously.</summary>
        private readonly bool _yieldOnMove = yieldOnMove;

        /// <summary>Whether disposal finishes asynchronously.</summary>
        private readonly bool _yieldOnDispose = yieldOnDispose;

        /// <summary>Gets how many times an enumerator was disposed.</summary>
        internal int DisposeCount { get; private set; }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IAsyncEnumerator<int> GetAsyncEnumerator(CancellationToken cancellationToken = default) => new Enumerator(this);

        /// <summary>Walks the scripted values.</summary>
        /// <param name="owner">The script being walked.</param>
        private sealed class Enumerator(ScriptedAsyncEnumerable owner) : IAsyncEnumerator<int>
        {
            /// <summary>The index of the current value.</summary>
            private int _index = -1;

            /// <inheritdoc/>
            public int Current => owner._values[_index];

            /// <inheritdoc/>
            public async ValueTask<bool> MoveNextAsync()
            {
                if (owner._yieldOnMove)
                {
                    await Task.Yield();
                }

                _index++;
                if (_index == owner._faultAt)
                {
                    throw new InvalidOperationException("scripted fault");
                }

                return _index < owner._values.Length;
            }

            /// <inheritdoc/>
            public async ValueTask DisposeAsync()
            {
                if (owner._yieldOnDispose)
                {
                    await Task.Yield();
                }

                owner.DisposeCount++;
            }
        }
    }
}
