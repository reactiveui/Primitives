// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Disposables;
using CsCheck;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Reactive.Disposables;

namespace ReactiveUI.Primitives.Reactive.Tests;

/// <summary>Checks disposal through both container views.</summary>
public partial class ContainerDisposableTests
{
    /// <summary>The maximum number of registrations and lifecycle changes.</summary>
    private const int ScriptLimit = 32;

    /// <summary>The disposal command in the generated script.</summary>
    private const int DisposeCommand = 3;

    /// <summary>Clear and Dispose release registrations through both faces, and additions after Dispose are released immediately.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task RegistrationsThroughBothFacesAreReleasedExactlyOnce() =>
        await Assert.That(static () => Gen.Int[0, DisposeCommand].Array[0, ScriptLimit].Sample(static commands =>
        {
            ContainerDisposable container = [];
            var disposalCounts = new int[commands.Length];
            List<int> retained = [];
            var disposed = false;
            for (var index = 0; index < commands.Length; index++)
            {
                switch (commands[index])
                {
                    case 0 or 1:
                    {
                        var registration = index;
                        var item = new ActionDisposable(() => disposalCounts[registration]++);
                        AddRegistration(container, item, commands[index] == 0);
                        if (!disposed)
                        {
                            retained.Add(index);
                        }

                        if (disposalCounts[index] != (disposed ? 1 : 0))
                        {
                            container.Dispose();
                            return false;
                        }

                        break;
                    }

                    default:
                    {
                        disposed |= commands[index] == DisposeCommand;
                        if (disposed)
                        {
                            container.Dispose();
                        }
                        else
                        {
                            container.Clear();
                        }

                        if (retained.Exists(itemIndex => disposalCounts[itemIndex] != 1))
                        {
                            container.Dispose();
                            return false;
                        }

                        retained.Clear();
                        break;
                    }
                }
            }

            container.Dispose();
            return disposalCounts.Where((_, index) => commands[index] is 0 or 1).All(static count => count == 1);
        })).ThrowsNothing();

    /// <summary>Registers an item either directly or through the composite view.</summary>
    /// <param name="container">The owner of both registrations.</param>
    /// <param name="item">The item to register.</param>
    /// <param name="direct">Whether to use the direct view.</param>
    private static void AddRegistration(ContainerDisposable container, ActionDisposable item, bool direct)
    {
        if (direct)
        {
            container.Add(item);
        }
        else
        {
            CompositeDisposable composite = container;
            composite.Add(item);
        }
    }
}
