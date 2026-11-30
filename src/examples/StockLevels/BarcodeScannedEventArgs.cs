// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace StockLevels;

/// <summary>Carries the barcode read from a stock bin.</summary>
/// <param name="barcode">The text on the label.</param>
[System.Diagnostics.DebuggerDisplay("{Barcode,nq}")]
public sealed class BarcodeScannedEventArgs(string barcode) : EventArgs
{
    /// <summary>Gets the text printed on the label.</summary>
    public string Barcode { get; } = barcode;
}
