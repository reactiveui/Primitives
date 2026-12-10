// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if PRIMITIVES_CORE
namespace ReactiveUI.Primitives.Core.Internal;
#elif REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Internal;
#else
namespace ReactiveUI.Primitives.Internal;
#endif

/// <summary>Where a direct emission loop delivers its notifications: an observer or a set of callbacks.</summary>
/// <typeparam name="T">The element type.</typeparam>
/// <remarks>Implemented by record structs, so one emission loop specializes per sink without allocating.</remarks>
internal interface IDirectSink<T>
{
    /// <summary>Delivers a value.</summary>
    /// <param name="value">The value.</param>
    void Next(T value);

    /// <summary>Delivers an error.</summary>
    /// <param name="error">The error.</param>
    void Error(Exception error);

    /// <summary>Delivers completion.</summary>
    void Completed();
}
