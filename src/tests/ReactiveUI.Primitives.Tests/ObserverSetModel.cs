// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks a copy-on-write observer set against a plain list, starting updates from stale snapshots.</summary>
internal static class ObserverSetModel
{
    /// <summary>The largest set built before the update.</summary>
    private const int MaxCount = 5;

    /// <summary>Updates a copy-on-write observer set starting from a snapshot the caller read earlier.</summary>
    /// <param name="storage">The published observer set.</param>
    /// <param name="current">The snapshot the update starts from.</param>
    /// <param name="observer">The observer to add or remove.</param>
    internal delegate void Update(ref object? storage, object? current, IObserver<int> observer);

    /// <summary>Gets a generator for one update: a set size, a starting snapshot, an operation and a removal target.</summary>
    internal static Gen<Step> Steps { get; } = Gen.Select(
        Gen.Int[0, MaxCount],
        Gen.Int[0, MaxCount],
        Gen.Bool,
        Gen.Int[0, MaxCount],
        static (count, snapshot, removing, target) => new Step(count, snapshot, removing, target));

    /// <summary>Builds a set of observers, then adds or removes one starting from an older snapshot.</summary>
    /// <param name="add">The retrying add under test.</param>
    /// <param name="remove">The retrying remove under test.</param>
    /// <param name="step">The generated step.</param>
    /// <returns><see langword="true"/> when the set holds what the list model holds, in the same order.</returns>
    internal static bool UpdateFromSnapshotMatchesTheList(Update add, Update remove, Step step)
    {
        object? storage = null;
        List<object?> snapshots = [null];
        List<IObserver<int>> model = [];
        for (var i = 0; i < step.Count; i++)
        {
            RecordingWitness<int> observer = new();
            add(ref storage, storage, observer);
            model.Add(observer);
            snapshots.Add(storage);
        }

        var snapshotIndex = step.SnapshotIndex % snapshots.Count;
        if (step.Removing && model.Count > 0)
        {
            // The thread removing an observer added it first, so its snapshot is never older than that addition.
            var targetIndex = step.TargetIndex % model.Count;
            var target = model[targetIndex];
            remove(ref storage, snapshots[Math.Max(snapshotIndex, targetIndex + 1)], target);
            _ = model.Remove(target);
        }
        else
        {
            RecordingWitness<int> incoming = new();
            add(ref storage, snapshots[snapshotIndex], incoming);
            model.Add(incoming);
        }

        return Flatten(storage).SequenceEqual(model);
    }

    /// <summary>Reads an observer set stored as nothing, one observer or an array.</summary>
    /// <param name="storage">The stored set.</param>
    /// <returns>The observers in order.</returns>
    private static IObserver<int>[] Flatten(object? storage) => storage switch
    {
        null => [],
        IObserver<int>[] many => many,
        _ => [(IObserver<int>)storage],
    };

    /// <summary>One generated update of an observer set.</summary>
    /// <param name="Count">How many observers the set holds first.</param>
    /// <param name="SnapshotIndex">Which earlier snapshot the update starts from.</param>
    /// <param name="Removing">Whether the update removes an observer instead of adding one.</param>
    /// <param name="TargetIndex">Which observer a removal targets.</param>
    internal readonly record struct Step(int Count, int SnapshotIndex, bool Removing, int TargetIndex);
}
