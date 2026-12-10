// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Internal;

/// <summary>Tests for <see cref="ObserverArrayHelpers"/>, the broadcast and remove-or-null helpers.</summary>
public class ObserverArrayHelpersTests
{
    /// <summary>Sentinel value broadcast through the helper.</summary>
    private const int Sentinel = 7;

    /// <summary>The fewest observers that make removal copy into a new array rather than return the empty one.</summary>
    private const int MinObserversForCopy = 2;

    /// <summary>The most observers a generated array holds.</summary>
    private const int MaxObservers = 8;

    /// <summary>Verifies <see cref="ObserverArrayHelpers.Broadcast{T}"/> short-circuits when the observer array is empty.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBroadcastEmpty_ThenNoOp()
    {
        IObserver<int>[] observers = [];

        ObserverArrayHelpers.Broadcast(observers, Sentinel);

        await Assert.That(observers).IsEmpty();
    }

    /// <summary>Verifies <see cref="ObserverArrayHelpers.Broadcast{T}"/> fans the value out to every observer in order.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenBroadcastMultiple_ThenEveryObserverReceivesValue()
    {
        RecordingWitness<int> first = new();
        RecordingWitness<int> second = new();
        RecordingWitness<int> third = new();
        IObserver<int>[] observers = [first, second, third];

        ObserverArrayHelpers.Broadcast(observers, Sentinel);

        await Assert.That(first.Values).IsCollectionEqualTo([Sentinel]);
        await Assert.That(second.Values).IsCollectionEqualTo([Sentinel]);
        await Assert.That(third.Values).IsCollectionEqualTo([Sentinel]);
    }

    /// <summary>Verifies <see cref="ObserverArrayHelpers.RemoveOrNull{T}"/> returns <see langword="null"/> when the observer is not present in the array.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenRemoveNotPresent_ThenReturnsNull()
    {
        IObserver<int>[] empty = [];
        RecordingWitness<int> resident = new();
        RecordingWitness<int> stranger = new();
        IObserver<int>[] current = [resident];

        var result = ObserverArrayHelpers.RemoveOrNull(current, stranger, empty);

        await Assert.That(result).IsNull();
    }

    /// <summary>Verifies <see cref="ObserverArrayHelpers.RemoveOrNull{T}"/> returns the empty sentinel when the array contains exactly one observer (the one being removed).</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenRemoveSingleton_ThenReturnsEmptySentinel()
    {
        IObserver<int>[] empty = [];
        RecordingWitness<int> only = new();
        IObserver<int>[] current = [only];

        var result = ObserverArrayHelpers.RemoveOrNull(current, only, empty);

        await Assert.That(result).IsSameReferenceAs(empty);
    }

    /// <summary>For any array of two or more observers and any position, removal drops that observer and keeps the others in order.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task RemoveOrNullRemovesOneObserverAndKeepsOrderForAnyPosition() =>
        await Assert.That(static () => Gen.Int[MinObserversForCopy, MaxObservers].SelectMany(static count => Gen.Select(Gen.Const(count), Gen.Int[0, count - 1]))
            .Sample(static (count, position) =>
            {
                IObserver<int>[] current = [.. Enumerable.Range(0, count).Select(static _ => (IObserver<int>)new RecordingWitness<int>())];
                var result = ObserverArrayHelpers.RemoveOrNull(current, current[position], []);
                IObserver<int>[] expected = [.. current[..position], .. current[(position + 1)..]];
                return result is not null && result.Length == expected.Length && result.Zip(expected).All(static pair => ReferenceEquals(pair.First, pair.Second));
            })).ThrowsNothing();

    /// <summary>Recording observer used to verify <c>Broadcast</c> reaches each slot.</summary>
    /// <typeparam name="T">The element type.</typeparam>
    private sealed class RecordingWitness<T> : IObserver<T>
    {
        /// <summary>Gets the captured <c>OnNext</c> values in order.</summary>
        public List<T> Values { get; } = [];

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnNext(T value) => Values.Add(value);

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
        }
    }
}
