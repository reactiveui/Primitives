// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

// Polyfill implementation adapted from SimonCropp/Polyfill (https://github.com/SimonCropp/Polyfill).

#if !NET7_0_OR_GREATER
namespace System.Diagnostics.CodeAnalysis;

/// <summary>Specifies that a constructor sets all required members, satisfying the compiler's required-member checks.</summary>
/// <remarks>
/// Excluded from coverage because this file compiles only when <c>!NET7_0_OR_GREATER</c>, so it never
/// exists in the net10.0 and net11.0 builds that coverage runs on. On older frameworks it stands in for the runtime type.
/// </remarks>
[ExcludeFromCodeCoverage]
[DebuggerNonUserCode]
[AttributeUsage(AttributeTargets.Constructor, AllowMultiple = false, Inherited = false)]
internal sealed class SetsRequiredMembersAttribute : Attribute;
#endif
