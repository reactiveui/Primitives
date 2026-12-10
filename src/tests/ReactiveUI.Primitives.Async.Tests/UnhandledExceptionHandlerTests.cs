// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Tests for <see cref="UnhandledExceptionHandler"/>.</summary>
public sealed class UnhandledExceptionHandlerTests
{
    /// <summary>Verifies unhandled exception reporting swallows handler failures.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenUnhandledExceptionHandlerThrows_ThenReportSwallowsFailure()
    {
        var completed = false;
        var previousHandler = UnhandledExceptionHandler.CurrentHandler;
        try
        {
            UnhandledExceptionHandler.Register(static _ => throw new InvalidOperationException("handler failure"));
            UnhandledExceptionHandler.ReportUnhandledException(new InvalidOperationException("reported failure"));
            completed = true;
        }
        finally
        {
            UnhandledExceptionHandler.Register(previousHandler);
        }

        await Assert.That(completed).IsTrue();
    }
}
