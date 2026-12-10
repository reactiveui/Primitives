// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Async.Disposables;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks that every terminal operator turns a resumable error into a thrown exception.</summary>
public partial class TerminalOperatorTests
{
    /// <summary>Gets the terminal operators that throw a resumable error from their source.</summary>
    /// <returns>One row per terminal operator.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static IEnumerable<Func<ResumeTerminal>> ResumeTerminals() =>
        new ResumeTerminal[]
        {
            new("CountAsync", static source => source.CountAsync().AsTask()),
            new("ToListAsync", static source => source.ToListAsync().AsTask()),
            new("SingleAsync", static source => source.SingleAsync().AsTask()),
            new("LastAsync", static source => source.LastAsync().AsTask()),
            new("LastOrDefaultAsync", static source => source.LastOrDefaultAsync().AsTask()),
        }.Select(static row => (Func<ResumeTerminal>)(() => row));

    /// <summary>A resumable error after a value makes the terminal operator throw that error.</summary>
    /// <param name="row">The terminal operator under test.</param>
    /// <returns>A task representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ResumeTerminals))]
    public async Task WhenSourceEmitsErrorResume_ThenTerminalThrowsSourceException(ResumeTerminal row)
    {
        InvalidOperationException expectedError = new(ResumeErrorMessage);
        var source = SignalAsync.Create<int>(async (observer, ct) =>
        {
            await observer.OnNextAsync(1, ct);
            await observer.OnErrorResumeAsync(expectedError, ct);
            await observer.OnCompletedAsync(Result.Success);
            return DisposableAsync.Empty;
        });

        var ex = await Assert.That(() => row.Run(source)).ThrowsExactly<InvalidOperationException>();

        await Assert.That(ex).IsSameReferenceAs(expectedError);
    }

    /// <summary>A terminal operator under test.</summary>
    /// <param name="Name">The operator name shown in the test name.</param>
    /// <param name="Run">Runs the operator over a source.</param>
    public sealed record ResumeTerminal(string Name, Func<IObservableAsync<int>, Task> Run)
    {
        /// <inheritdoc/>
        public override string ToString() => Name;
    }
}
