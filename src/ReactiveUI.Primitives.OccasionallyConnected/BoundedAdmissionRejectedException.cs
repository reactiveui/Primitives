// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Represents a bounded queue admission rejection.</summary>
internal sealed class BoundedAdmissionRejectedException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="BoundedAdmissionRejectedException"/> class.</summary>
    internal BoundedAdmissionRejectedException()
    {
    }

    /// <summary>Initializes a new instance of the <see cref="BoundedAdmissionRejectedException"/> class.</summary>
    /// <param name="message">The rejection message.</param>
    internal BoundedAdmissionRejectedException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="BoundedAdmissionRejectedException"/> class.</summary>
    /// <param name="message">The rejection message.</param>
    /// <param name="innerException">The inner exception.</param>
    internal BoundedAdmissionRejectedException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
