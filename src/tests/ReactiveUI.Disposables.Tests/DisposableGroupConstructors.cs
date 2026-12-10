// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>The constructors of a group of disposables that are disposed together.</summary>
/// <typeparam name="TGroup">The group type.</typeparam>
/// <param name="Empty">Creates an empty group.</param>
/// <param name="Pair">Creates a group holding two disposables.</param>
/// <param name="Triple">Creates a group holding three disposables.</param>
/// <param name="FromArray">Creates a group holding the disposables in an array.</param>
internal sealed record DisposableGroupConstructors<TGroup>(
    Func<TGroup> Empty,
    Func<IDisposable, IDisposable, TGroup> Pair,
    Func<IDisposable, IDisposable, IDisposable, TGroup> Triple,
    Func<IDisposable[], TGroup> FromArray)
    where TGroup : ICollection<IDisposable>, IsDisposed, IDisposable;
