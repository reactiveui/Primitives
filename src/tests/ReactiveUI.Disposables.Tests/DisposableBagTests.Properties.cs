// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Property-based checks for the one-shot disposable groups.</summary>
public partial class DisposableBagTests
{
    /// <summary>The most disposables generated for one group.</summary>
    private const int MemberMaximum = 20;

    /// <summary>The most times a group is disposed.</summary>
    private const int DisposeRepeatMaximum = 3;

    /// <summary>The number of bags that each member belongs to in the constructor check.</summary>
    private const int TwoBags = 2;

    /// <summary>Generates a group size.</summary>
    private static readonly Gen<int> MemberCounts = Gen.Int[0, MemberMaximum];

    /// <summary>Every disposable added to a bag is disposed exactly once, whether it was added before or after the bag was disposed, and null is ignored.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Dispose_WhenDisposablesAreAddedAroundIt_ThenEachIsDisposedExactlyOnce() =>
        await Assert.That(static () => Gen.Select(MemberCounts, Gen.Int[0, MemberMaximum], Gen.Int[1, DisposeRepeatMaximum]).Sample(static (count, disposeAt, repeats) =>
        {
            DisposableBag bag = new();
            var members = new OnceCounted[count];
            for (var i = 0; i < count; i++)
            {
                members[i] = new();
                bag.Add(null!);
                bag.Add(members[i]);
                if (i == disposeAt)
                {
                    DisposeRepeatedly(bag, repeats);
                }
            }

            DisposeRepeatedly(bag, repeats);

            return bag.IsDisposed && Array.TrueForAll(members, static member => member.Disposals == 1);
        })).ThrowsNothing();

    /// <summary>The seeded constructors hold their members until disposal and dispose each once.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Constructors_WhenSeededWithMembers_ThenDisposeEachMemberOnce() =>
        await Assert.That(static () => Gen.Int[1, DisposeRepeatMaximum].Sample(static repeats =>
        {
            OnceCounted a = new();
            OnceCounted b = new();
            OnceCounted c = new();
            DisposableBag pair = new(a, b);
            DisposableBag triple = new(a, b, c);
            pair.Add(c);
            DisposeRepeatedly(pair, repeats);
            var afterPair = a.Disposals == 1 && b.Disposals == 1 && c.Disposals == 1;
            DisposeRepeatedly(triple, repeats);

            return afterPair && a.Disposals == TwoBags && b.Disposals == TwoBags && c.Disposals == TwoBags;
        })).ThrowsNothing();

    /// <summary>Combined scopes and disposable arrays dispose every member exactly once however often they are disposed.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CombineAndCreate_WhenDisposedRepeatedly_ThenDisposeEveryMemberOnce() =>
        await Assert.That(static () => Gen.Select(MemberCounts, Gen.Int[1, DisposeRepeatMaximum]).Sample(static (count, repeats) =>
        {
            var combined = Enumerable.Range(0, count).Select(static _ => new OnceCounted()).ToArray();
            var array = Enumerable.Range(0, count).Select(static _ => new OnceCounted()).ToArray();
            var combinedScope = Scope.Combine(combined);
            var arrayScope = MultipleDisposable.Create(array);
            OnceCounted actionRuns = new();
            var actionScope = Scope.Create(actionRuns, static counter => counter.Dispose());

            for (var i = 0; i < repeats; i++)
            {
                combinedScope.Dispose();
                arrayScope.Dispose();
                actionScope.Dispose();
            }

            return Array.TrueForAll(combined, static member => member.Disposals == 1)
                && Array.TrueForAll(array, static member => member.Disposals == 1)
                && actionRuns.Disposals == 1;
        })).ThrowsNothing();

    /// <summary>Disposes a group several times.</summary>
    /// <param name="group">The group.</param>
    /// <param name="repeats">How many times to dispose it.</param>
    private static void DisposeRepeatedly(DisposableBag group, int repeats)
    {
        for (var i = 0; i < repeats; i++)
        {
            group.Dispose();
        }
    }

    /// <summary>A disposable that counts how often it is disposed.</summary>
    private sealed class OnceCounted : IDisposable
    {
        /// <summary>The number of times the instance was disposed.</summary>
        private int _disposals;

        /// <summary>Gets how often the instance was disposed.</summary>
        public int Disposals => Volatile.Read(ref _disposals);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => Interlocked.Increment(ref _disposals);
    }
}
