// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Property-based checks that every single-slot disposable follows its replacement and disposal rules.</summary>
public partial class SlotTests
{
    /// <summary>The number of distinct script operations.</summary>
    private const int OperationCount = 7;

    /// <summary>The most operations in one run.</summary>
    private const int RunLengthMaximum = 14;

    /// <summary>The operations below this value assign a fresh disposable.</summary>
    private const int AssignOperations = 5;

    /// <summary>The most times an action disposable is disposed.</summary>
    private const int DisposeRepeatMaximum = 5;

    /// <summary>The number of slot types under test.</summary>
    private const int SlotKindCount = 7;

    /// <summary>Selects <see cref="Slot"/>.</summary>
    private const int SlotKind = 0;

    /// <summary>Selects <see cref="SingleReplaceableDisposable"/>.</summary>
    private const int SingleReplaceableKind = 1;

    /// <summary>Selects <see cref="AssignmentSlot"/>.</summary>
    private const int AssignmentSlotKind = 2;

    /// <summary>Selects <see cref="SingleDisposable"/>.</summary>
    private const int SingleDisposableKind = 3;

    /// <summary>Selects <see cref="SwapDisposable"/>.</summary>
    private const int SwapKind = 4;

    /// <summary>Selects <see cref="MutableDisposable"/>.</summary>
    private const int MutableKind = 5;

    /// <summary>Generates scripts of assignments and disposals.</summary>
    private static readonly Gen<List<int>> Scripts = Gen.Int[0, OperationCount - 1].List[0, RunLengthMaximum];

    /// <summary>Generates which slot type to test.</summary>
    private static readonly Gen<int> SlotKinds = Gen.Int[0, SlotKindCount - 1];

    /// <summary>Generates how often an action disposable is disposed.</summary>
    private static readonly Gen<int> DisposeRepeats = Gen.Int[1, DisposeRepeatMaximum];

    /// <summary>How a slot treats an assignment.</summary>
    private enum Policy
    {
        /// <summary>The previous value is disposed.</summary>
        ReplaceAndDispose = 0,

        /// <summary>The previous value is dropped without being disposed.</summary>
        ReplaceAndKeep = 1,

        /// <summary>A second assignment throws.</summary>
        AssignOnce = 2,
    }

    /// <summary>Random assignment and disposal scripts agree with each slot type's rules, and nothing is disposed twice or leaked.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SlotTypes_WhenRandomlyAssignedAndDisposed_ThenFollowTheirReplacementRules() =>
        await Assert.That(static () => Gen.Select(SlotKinds, Scripts).Sample(static (kind, script) =>
        {
            Counter actionRuns = new();
            SlotModel model = new(Create(kind, actionRuns), actionRuns);

            return script.TrueForAll(model.Apply);
        })).ThrowsNothing();

    /// <summary>However often an action, boolean or cancellation disposable is disposed, its effect happens once and its flag flips once.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ActionBooleanAndCancellationDisposables_WhenDisposedRepeatedly_ThenActOnce() =>
        await Assert.That(static () => DisposeRepeats.Sample(static repeats =>
        {
            Counter runs = new();
            ActionDisposable action = new(runs.Increment);
            BooleanDisposable boolean = new();
            CancellationDisposable cancellation = new();
            var ok = !action.IsDisposed && !boolean.IsDisposed && !cancellation.IsDisposed && !cancellation.Token.IsCancellationRequested;

            for (var i = 0; i < repeats; i++)
            {
                action.Dispose();
                boolean.Dispose();
                cancellation.Dispose();
            }

            return ok && runs.Runs == 1 && action.IsDisposed && boolean.IsDisposed && cancellation.IsDisposed && cancellation.Token.IsCancellationRequested;
        })).ThrowsNothing();

    /// <summary>Concurrent assignments and disposal leave every assigned value disposed exactly once.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SwapDisposable_WhenAssignedWhileDisposed_ThenNoValueLeaks() =>
        await Assert.That(static () => Gen.Int[1, RunLengthMaximum].Sample(static count =>
        {
            SwapDisposable slot = new();
            var values = Enumerable.Range(0, count).Select(static _ => new Tracked()).ToArray();

            Parallel.Invoke(
                () =>
                {
                    foreach (var value in values)
                    {
                        slot.Disposable = value;
                    }
                },
                slot.Dispose);
            slot.Dispose();

            return Array.TrueForAll(values, static value => value.Disposals == 1);
        })).ThrowsNothing();

    /// <summary>Builds a slot of the requested type.</summary>
    /// <param name="kind">The slot type selector.</param>
    /// <param name="counter">Counts runs of the constructor action, for types that take one.</param>
    /// <returns>The slot under test.</returns>
    private static SlotUnderTest Create(int kind, Counter counter)
    {
        switch (kind)
        {
            case SlotKind:
            {
                Slot slot = new(counter.Increment);
                return new(Policy.ReplaceAndDispose, true, slot.Create, slot.Dispose, () => slot.IsDisposed);
            }

            case SingleReplaceableKind:
            {
                SingleReplaceableDisposable slot = new(counter.Increment);
                return new(Policy.ReplaceAndDispose, true, slot.Create, slot.Dispose, () => slot.IsDisposed);
            }

            case AssignmentSlotKind:
            {
                AssignmentSlot slot = new(counter.Increment);
                return new(Policy.AssignOnce, true, slot.Create, slot.Dispose, () => slot.IsDisposed);
            }

            case SingleDisposableKind:
            {
                SingleDisposable slot = new(counter.Increment);
                return new(Policy.AssignOnce, true, slot.Create, slot.Dispose, () => slot.IsDisposed);
            }

            case SwapKind:
            {
                SwapDisposable slot = new();
                return new(Policy.ReplaceAndDispose, false, value => slot.Disposable = value, slot.Dispose, () => slot.IsDisposed);
            }

            case MutableKind:
            {
                MutableDisposable slot = new();
                return new(Policy.ReplaceAndKeep, false, value => slot.Disposable = value, slot.Dispose, () => slot.IsDisposed);
            }

            default:
            {
                OnceDisposable slot = new();
                return new(Policy.AssignOnce, false, value => slot.Disposable = value, slot.Dispose, () => slot.IsDisposed);
            }
        }
    }

    /// <summary>Counts how often an action ran.</summary>
    private sealed class Counter
    {
        /// <summary>Gets how many times <see cref="Increment"/> ran.</summary>
        public int Runs { get; private set; }

        /// <summary>Records one run.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Increment() => Runs++;
    }

    /// <summary>A disposable that counts how often it is disposed.</summary>
    private sealed class Tracked : IDisposable
    {
        /// <summary>The number of times the instance was disposed.</summary>
        private int _disposals;

        /// <summary>Gets how often the instance was disposed.</summary>
        public int Disposals => Volatile.Read(ref _disposals);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => Interlocked.Increment(ref _disposals);
    }

    /// <summary>The per-type rules, run in step with a real slot.</summary>
    /// <param name="slot">The slot under test.</param>
    /// <param name="actionRuns">Counts runs of the constructor action.</param>
    private sealed class SlotModel(SlotUnderTest slot, Counter actionRuns)
    {
        /// <summary>How often each assigned value should have been disposed.</summary>
        private readonly Dictionary<Tracked, int> _expected = [];

        /// <summary>The value the slot should hold.</summary>
        private Tracked? _current;

        /// <summary>Whether the slot should be disposed.</summary>
        private bool _disposed;

        /// <summary>Runs one operation and checks the slot against the model.</summary>
        /// <param name="operation">The operation selector.</param>
        /// <returns><see langword="true"/> when the slot agrees with the model.</returns>
        public bool Apply(int operation)
        {
            var stepOk = operation < AssignOperations ? AssignFresh() : DisposeSlot();

            return stepOk
                && slot.IsDisposed() == _disposed
                && actionRuns.Runs == (slot.HasAction && _disposed ? 1 : 0)
                && _expected.All(static pair => pair.Key.Disposals == pair.Value);
        }

        /// <summary>Assigns a fresh value and updates the model.</summary>
        /// <returns><see langword="true"/> when the slot threw exactly when the model says it should.</returns>
        private bool AssignFresh()
        {
            Tracked value = new();
            _expected[value] = 0;
            var refused = IsRefused(value);
            var expectRefused = !_disposed && _current is not null && slot.Policy == Policy.AssignOnce;

            if (_disposed)
            {
                _expected[value]++;
            }
            else if (!expectRefused)
            {
                if (slot.Policy == Policy.ReplaceAndDispose && _current is not null)
                {
                    _expected[_current]++;
                }

                _current = value;
            }

            return refused == expectRefused;
        }

        /// <summary>Disposes the slot, which disposes the held value the first time only.</summary>
        /// <returns>Always <see langword="true"/>.</returns>
        private bool DisposeSlot()
        {
            slot.Dispose();
            if (!_disposed && _current is not null)
            {
                _expected[_current]++;
            }

            _disposed = true;
            _current = null;
            return true;
        }

        /// <summary>Assigns a value and reports whether the slot refused it with an exception.</summary>
        /// <param name="value">The value.</param>
        /// <returns><see langword="true"/> when the assignment threw.</returns>
        private bool IsRefused(Tracked value)
        {
            try
            {
                slot.Assign(value);
                return false;
            }
            catch (InvalidOperationException)
            {
                return true;
            }
        }
    }

    /// <summary>A slot reduced to the operations the model drives.</summary>
    /// <param name="Policy">How the slot treats an assignment.</param>
    /// <param name="HasAction">Whether the slot runs a constructor action on disposal.</param>
    /// <param name="Assign">Assigns a value.</param>
    /// <param name="Dispose">Disposes the slot.</param>
    /// <param name="IsDisposed">Reads the disposed flag.</param>
    private sealed record SlotUnderTest(Policy Policy, bool HasAction, Action<IDisposable> Assign, Action Dispose, Func<bool> IsDisposed);
}
