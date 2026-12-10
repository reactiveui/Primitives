// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
using System.Diagnostics.CodeAnalysis;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Internal;
#else
namespace ReactiveUI.Primitives.Internal;
#endif

/// <summary>Disposes an async resource once the work that uses it has finished.</summary>
internal static class AsyncDisposal
{
    /// <summary>Awaits <paramref name="work"/>, then disposes <paramref name="resource"/> whether the work succeeded or failed.</summary>
    /// <typeparam name="TResource">The resource type; generic so a struct resource is not boxed.</typeparam>
    /// <typeparam name="TResult">The result type of <paramref name="work"/>.</typeparam>
    /// <param name="resource">The resource <paramref name="work"/> uses.</param>
    /// <param name="work">The work running over <paramref name="resource"/>.</param>
    /// <returns>The result of <paramref name="work"/>.</returns>
    /// <remarks>
    /// Excluded from coverage because an await inside a finally makes the compiler test the pending exception for a
    /// non-Exception object before rethrowing it. C# code cannot throw such an object, so that branch is unreachable.
    /// This method holds only the try/finally, so callers keep their own logic covered. Both reachable paths, success
    /// and failure, run in <c>CollectArraySignalTests.CollectArrayAsyncMatchesTheSourceAndDisposesOnce</c>.
    /// </remarks>
    [ExcludeFromCodeCoverage]
    internal static async Task<TResult> DisposeAfterAsync<TResource, TResult>(TResource resource, Task<TResult> work)
        where TResource : IAsyncDisposable
    {
        try
        {
            return await work.ConfigureAwait(false);
        }
        finally
        {
            await resource.DisposeAsync().ConfigureAwait(false);
        }
    }
}
#endif
