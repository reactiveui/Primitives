// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Signals;

/// <summary>A signal that is both an observer and observable of the same type.</summary>
/// <typeparam name="T">The value type observed and emitted.</typeparam>
public interface ISignal<T> : ISignal<T, T>;
