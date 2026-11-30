// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks terminal results and cardinality failures against LINQ.</summary>
public partial class TerminalOperatorTests
{
    /// <summary>The largest generated input.</summary>
    private const int PropertyLimit = 24;

    /// <summary>Terminals return the expected value or reject an input with the wrong cardinality.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task TerminalResultsMatchLinq() =>
        Gen.Select(Gen.Int.Array[0, PropertyLimit], Gen.Int).SampleAsync(static async (values, probe) =>
        {
            var token = CancellationToken.None;
            var source = values.ToAsyncSignal();
            await Assert.That(await source.CountAsync(token)).IsEqualTo(values.Length);
            await Assert.That(await source.CountAsync(value => value >= probe, token)).IsEqualTo(values.Count(value => value >= probe));
            await Assert.That(await source.FirstOrDefaultAsync(token)).IsEqualTo(values.FirstOrDefault());
            await Assert.That(await source.LastOrDefaultAsync(token)).IsEqualTo(values.LastOrDefault());

            if (values.Length == 1)
            {
                await Assert.That(await source.SingleAsync(token)).IsEqualTo(values[0]);
            }
            else
            {
                await Assert.That(async () => await source.SingleAsync(token)).ThrowsExactly<InvalidOperationException>();
            }
        });
}
