// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using ReactiveUI.Primitives.Advanced;

namespace ReactiveUI.Primitives.Extensions.Operators;

/// <summary>Forwards non-null strings that match the regex and terminates on matching errors.</summary>
/// <param name="source">The source observable emitting strings.</param>
/// <param name="regex">The regex to use for filtering.</param>
public sealed class FilterRegexObservable(
    IObservable<string> source,
    Regex regex) : IObservable<string>
{
    /// <summary>Default match timeout for regex filters constructed from string patterns.</summary>
    private static readonly TimeSpan DefaultRegexMatchTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Initializes a new instance of the <see cref="FilterRegexObservable"/> class from a pattern string with a 30-second match timeout.</summary>
    /// <param name="source">The source observable emitting strings.</param>
    /// <param name="regexPattern">The regular expression pattern.</param>
    public FilterRegexObservable(IObservable<string> source, string regexPattern)
        : this(source, CreateRegex(regexPattern))
    {
    }

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<string> observer)
    {
        InvalidOperationExceptionHelper.ThrowIfNull(source);
        InvalidOperationExceptionHelper.ThrowIfNull(regex);
        ArgumentExceptionHelper.ThrowIfNull(observer);
        FilterRegexWitness witness = new(observer, regex);
        witness.SetSubscription(source.Subscribe(witness));
        return witness;
    }

    /// <summary>Compiles <paramref name="regexPattern"/> with <see cref="DefaultRegexMatchTimeout"/>.</summary>
    /// <param name="regexPattern">The regular expression pattern.</param>
    /// <returns>The bounded regular expression.</returns>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Security",
        "SES1303:Regular-expression pattern must not be built from non-constant data",
        Justification = "This overload exists to take the caller's pattern; the match timeout bounds evaluation time.")]
    private static Regex CreateRegex(string regexPattern) =>
        new(regexPattern, RegexOptions.None, DefaultRegexMatchTimeout);

    /// <summary>Observer that forwards matching strings and turns a failure raised by the match into an error.</summary>
    /// <param name="downstream">The downstream observer receiving strings that match the regex.</param>
    /// <param name="regex">The regex used for filtering.</param>
    private sealed class FilterRegexWitness(
        IObserver<string> downstream,
        Regex regex) : IObserver<string>, IDisposable
    {
        /// <summary>The upstream subscription.</summary>
        private IDisposable? _subscription;

        /// <summary>Non-zero once a terminal notification was sent or the subscription was disposed.</summary>
        private int _stopped;

        /// <inheritdoc/>
        public void OnNext(string value)
        {
            if (Volatile.Read(ref _stopped) != 0)
            {
                return;
            }

            bool isMatch;
            try
            {
                isMatch = value is not null && regex.IsMatch(value);
            }
            catch (Exception ex)
            {
                // A failed match (for example a timeout) ends the sequence, so later values never run the match again.
                OnError(ex);
                return;
            }

            if (isMatch)
            {
                downstream.OnNext(value!);
            }
        }

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            if (!TryStop())
            {
                return;
            }

            downstream.OnError(error);
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            if (!TryStop())
            {
                return;
            }

            downstream.OnCompleted();
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            _ = Interlocked.Exchange(ref _stopped, 1);
            SinkSubscription.Dispose(ref _subscription);
        }

        /// <summary>Assigns the upstream subscription, disposing it at once when this witness has stopped.</summary>
        /// <param name="subscription">The upstream subscription.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SetSubscription(IDisposable subscription) => SinkSubscription.Set(ref _subscription, subscription);

        /// <summary>Marks the witness stopped and releases the upstream subscription.</summary>
        /// <returns><see langword="true"/> when this call stopped the witness.</returns>
        private bool TryStop()
        {
            if (Interlocked.Exchange(ref _stopped, 1) != 0)
            {
                return false;
            }

            SinkSubscription.Dispose(ref _subscription);
            return true;
        }
    }
}
