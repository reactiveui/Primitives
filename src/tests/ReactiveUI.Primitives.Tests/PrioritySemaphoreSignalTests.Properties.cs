// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks priority delivery when capacity changes and at termination.</summary>
public sealed partial class PrioritySemaphoreSignalTests
{
    /// <summary>The maximum generated queue length.</summary>
    private const int QueueLimit = 36;

    /// <summary>Raising capacity drains the smallest queued values, then only successful completion flushes the remainder.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CapacityAndTerminationFollowThePriorityQueueModel() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, QueueLimit], Gen.Int[0, QueueLimit], Gen.Bool)
            .Sample(static (values, capacity, fail) =>
            {
                using PrioritySemaphoreSignal<int> signal = new(0);
                RecordingWitness<int> recording = new();
                using var subscription = signal.Subscribe(recording);
                foreach (var value in values)
                {
                    signal.OnNext(value);
                }

                var noneBeforeCapacity = recording.Values.Count == 0;
                var sorted = values.Order().ToArray();
                signal.MaximumCount = capacity;
                var capacityMatches = recording.Values.SequenceEqual(sorted.Take(capacity));

                var error = new InvalidOperationException("Input failed");
                if (fail)
                {
                    signal.OnError(error);
                }
                else
                {
                    signal.OnCompleted();
                }

                var terminalMatches = fail
                    ? recording.Values.SequenceEqual(sorted.Take(capacity)) && recording.Errors.SequenceEqual([error]) && recording.Completed == 0
                    : recording.CompletedWith(sorted);
                return noneBeforeCapacity && capacityMatches && terminalMatches;
            })).ThrowsNothing();
}
