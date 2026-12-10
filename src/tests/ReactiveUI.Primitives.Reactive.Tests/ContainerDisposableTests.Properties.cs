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

    /// <summary>The clear command in the generated script; lower commands add a registration through one of the views.</summary>
    private const int ClearCommand = 3;

    /// <summary>The disposal command in the generated script.</summary>
    private const int DisposeCommand = 4;

    /// <summary>The add command that registers through the composite view.</summary>
    private const int CompositeAddCommand = 1;

    /// <summary>Clear and Dispose release registrations made through every path, and additions after Dispose are released immediately.</summary>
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
                    case < ClearCommand:
                    {
                        var registration = index;
                        var item = new ActionDisposable(() => disposalCounts[registration]++);
                        AddRegistration(container, item, commands[index]);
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
            return disposalCounts.Where((_, index) => commands[index] < ClearCommand).All(static count => count == 1);
        })).ThrowsNothing();

    /// <summary>Registers an item directly, through the composite view, or through <c>DisposeWith</c>.</summary>
    /// <param name="container">The owner of the registrations.</param>
    /// <param name="item">The item to register.</param>
    /// <param name="command">The add command that picks the path.</param>
    private static void AddRegistration(ContainerDisposable container, ActionDisposable item, int command)
    {
        if (command == 0)
        {
            container.Add(item);
        }
        else if (command == CompositeAddCommand)
        {
            CompositeDisposable composite = container;
            composite.Add(item);
        }
        else
        {
            _ = item.DisposeWith(container);
        }
    }
}
