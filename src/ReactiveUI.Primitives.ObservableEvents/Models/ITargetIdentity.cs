// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.ObservableEvents.Models;

/// <summary>A requested host identified by its fully qualified name.</summary>
internal interface ITargetIdentity
{
    /// <summary>Gets the host's fully qualified name, used to drop repeated requests.</summary>
    string Identity { get; }
}
