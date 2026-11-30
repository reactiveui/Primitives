// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks the ownership and waiter count for cancelled and successful acquisitions.</summary>
public partial class AsyncSerialGateTests
{
    /// <summary>The maximum number of wait attempts while another owner holds the gate.</summary>
    private const int AttemptLimit = 12;

    /// <summary>A waiter remains queued while the gate is owned and leaves the queue on cancellation or acquisition.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task ContendedWaitsLeaveTheQueueAfterCancellationOrAcquisition() =>
        Gen.Bool.Array[1, AttemptLimit].SampleAsync(static async attempts =>
        {
            using AsyncSerialGate gate = new();
            foreach (var cancel in attempts)
            {
                using CancellationTokenSource cancellation = new();
                var held = await gate.EnterAsync(cancellation.Token);
                var waiting = gate.WaitForEntryAsync(cancellation.Token).AsTask();
                await Assert.That(waiting.IsCompleted).IsFalse();
                await Assert.That(gate.WaitersCount).IsEqualTo(1);
                if (cancel)
                {
                    await cancellation.CancelAsync();
                    await Assert.That(async () => await waiting).Throws<OperationCanceledException>();
                    held.Dispose();
                }
                else
                {
                    held.Dispose();
                    using var acquired = await waiting;
                }

                await Assert.That(gate.WaitersCount).IsEqualTo(0);
            }
        });
}
