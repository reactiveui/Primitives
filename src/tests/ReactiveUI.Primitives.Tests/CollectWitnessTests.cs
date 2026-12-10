// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Tests argument validation of <see cref="CollectWitness{T}"/>.</summary>
public sealed class CollectWitnessTests
{
    /// <summary>A null observer is rejected by the timed constructor.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Constructor_NullObserver_ThrowsArgumentNull() =>
        await Assert.That(static () => new CollectWitness<int>(null!, TimeSpan.Zero, Sequencer.Immediate))
            .ThrowsExactly<ArgumentNullException>();

    /// <summary>A null sequencer is rejected by the timed constructor.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Constructor_NullSequencer_ThrowsArgumentNull() =>
        await Assert.That(static () => new CollectWitness<int>(new IgnoringObserver(), TimeSpan.Zero, null!))
            .ThrowsExactly<ArgumentNullException>();

    /// <summary>
    /// A flush that fires after the witness stopped but before it disposed the timer delivers nothing. The downstream
    /// error handler runs the pending flush, which is the window a timer thread can hit.
    /// </summary>
    /// <param name="complete">Whether the witness stops by completing rather than by an error.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FlushRunningAfterStopDeliversNothing(bool complete)
    {
        ManualSequencer sequencer = new();
        List<IList<int>> batches = [];
        var terminals = 0;
        TerminalHookObserver downstream = new(batches.Add, () =>
        {
            terminals++;
            sequencer.RunPending();
        });
        CollectWitness<int> witness = new(downstream, TimeSpan.FromSeconds(1), sequencer);

        witness.OnNext(1);
        if (complete)
        {
            witness.OnCompleted();
        }
        else
        {
            witness.OnError(new InvalidOperationException("stop"));
        }

        // Completion hands the open window over as its final batch; an error drops it. The flush adds nothing either way.
        await Assert.That(batches.Count).IsEqualTo(complete ? 1 : 0);
        await Assert.That(terminals).IsEqualTo(1);
    }

    /// <summary>Records values and runs a hook on either terminal notification.</summary>
    /// <param name="onNext">Receives each batch.</param>
    /// <param name="onTerminal">Runs on completion or error.</param>
    private sealed class TerminalHookObserver(Action<IList<int>> onNext, Action onTerminal) : IObserver<IList<int>>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnCompleted() => onTerminal();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnError(Exception error) => onTerminal();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnNext(IList<int> value) => onNext(value);
    }

    /// <summary>Observer that ignores every notification.</summary>
    private sealed class IgnoringObserver : IObserver<IList<int>>
    {
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnCompleted()
        {
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnError(Exception error)
        {
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnNext(IList<int> value)
        {
        }
    }
}
