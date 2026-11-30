// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

[assembly: TestExecutor<ReactiveUI.Primitives.Async.Tests.UnhandledExceptionTestExecutor>]
[assembly: NotInParallel]

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Saves and restores the <see cref="UnhandledExceptionHandler"/> global state around each test.</summary>
public sealed class UnhandledExceptionTestExecutor : ITestExecutor
{
    /// <inheritdoc/>
    public async ValueTask ExecuteTest(TestContext context, Func<ValueTask> action)
    {
        var previousHandler = UnhandledExceptionHandler.CurrentHandler;
        try
        {
            await action();
        }
        finally
        {
            UnhandledExceptionHandler.Register(previousHandler);
        }
    }
}
