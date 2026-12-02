// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks task terminals against finite sequences and their errors.</summary>
public partial class TaskSignalTests
{
    /// <summary>The longest generated sequence.</summary>
    private const int PropertyLimit = 24;

    /// <summary>Successful task terminals match LINQ, and collecting a failed source preserves its exception.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task TaskTerminalsMatchFiniteSequences() =>
        Gen.Int.Array[0, PropertyLimit].SampleAsync(static async values =>
        {
            var source = values.ToSignal();
            var token = CancellationToken.None;
            await Assert.That(await source.CountAsync(token)).IsEqualTo(values.Length);
            await Assert.That(await source.AnyAsync(token)).IsEqualTo(values.Length > 0);
            await Assert.That((await source.ToListAsync()).SequenceEqual(values)).IsTrue();

            if (values.Length == 0)
            {
                await Assert.That(async () => await source.FirstAsync(token)).ThrowsExactly<InvalidOperationException>();
                await Assert.That(async () => await source.LastAsync(token)).ThrowsExactly<InvalidOperationException>();
            }
            else
            {
                await Assert.That(await source.FirstAsync(token)).IsEqualTo(values[0]);
                await Assert.That(await source.LastAsync(token)).IsEqualTo(values[^1]);
            }

            var expected = new InvalidOperationException("Source failed");
            var actual = await Assert.That(async () => await source.Concat(Signal.Throw<int>(expected)).ToListAsync())
                .ThrowsExactly<InvalidOperationException>();
            await Assert.That(actual).IsSameReferenceAs(expected);
        });
}
