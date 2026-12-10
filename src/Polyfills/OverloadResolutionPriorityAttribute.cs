// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if !NET9_0_OR_GREATER
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;

namespace System.Runtime.CompilerServices;

/// <summary>Specifies the relative priority of a member during overload resolution.</summary>
/// <param name="priority">The overload resolution priority.</param>
/// <remarks>
/// Excluded from coverage because this file compiles only when <c>!NET9_0_OR_GREATER</c>, so it never
/// exists in the net10.0 and net11.0 builds that coverage runs on. On older frameworks it stands in for the runtime type.
/// </remarks>
[ExcludeFromCodeCoverage]
[DebuggerNonUserCode]
[AttributeUsage(
    AttributeTargets.Method | AttributeTargets.Constructor | AttributeTargets.Property,
    Inherited = false)]
internal sealed class OverloadResolutionPriorityAttribute(int priority) : Attribute
{
    /// <summary>Gets the overload resolution priority.</summary>
    public int Priority { get; } = priority;
}
#endif
