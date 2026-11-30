// Copyright (c) 2019-2026 ReactiveUI Association Incorporated. All rights reserved.
// ReactiveUI Association Incorporated licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text;
using ReactiveUI.Primitives.Benchmarks.Configs;

namespace ReactiveUI.Primitives.Benchmarks;

/// <summary>Entry point for benchmark execution and smoke-test mode.</summary>
internal static class Program
{
    /// <summary>Executes benchmarks, or runs a deterministic smoke check with <c>--smoke</c>.</summary>
    /// <param name="args">BenchmarkDotNet command-line arguments.</param>
    /// <returns>A task that completes when execution is finished.</returns>
    internal static async Task Main(string[] args)
    {
        if (HasSwitch(args, "--alloc"))
        {
            await using var allocationReport = OpenReport();
            new AllocationProbe(allocationReport).Run();
            return;
        }

        if (HasSwitch(args, "--smoke"))
        {
            await using var smokeReport = OpenReport();
            StringBuilder capturedOutput = new();
            await new SmokeBenchmarkRunner(capturedOutput).RunAsync();
            var captured = capturedOutput.ToString();
            await smokeReport.WriteAsync(captured);
            SmokeParityValidator.Validate(captured, smokeReport);
            return;
        }

        if (HasSwitch(args, "--extensions-smoke"))
        {
            await using var extensionsReport = OpenReport();
            RunExtensionComparisonSmoke(extensionsReport);
            return;
        }

        BenchmarkHost.Run(typeof(Program).Assembly, args);
    }

    /// <summary>Reports whether the command line carries a switch, ignoring case.</summary>
    /// <param name="args">The command line arguments.</param>
    /// <param name="name">The switch to look for.</param>
    /// <returns><see langword="true"/> when the switch is present; otherwise, <see langword="false"/>.</returns>
    private static bool HasSwitch(string[] args, string name)
    {
        foreach (var arg in args)
        {
            if (string.Equals(arg, name, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Opens an auto-flushing writer over standard output for the smoke and allocation reports.</summary>
    /// <returns>The report writer.</returns>
    private static StreamWriter OpenReport() => new(Console.OpenStandardOutput()) { AutoFlush = true };

    /// <summary>Runs the extension comparison scenarios once to validate benchmark delegates.</summary>
    /// <param name="report">The writer that receives the progress lines.</param>
    private static void RunExtensionComparisonSmoke(TextWriter report)
    {
        RunExtensionScenarioSet(
            nameof(ReactiveExtensionsComparisonBenchmarks.PrimitivesScenarios),
            ReactiveExtensionsComparisonBenchmarks.PrimitivesScenarios,
            report);
        RunExtensionScenarioSet(
            nameof(ReactiveExtensionsComparisonBenchmarks.ReactiveUIExtensionsScenarios),
            ReactiveExtensionsComparisonBenchmarks.ReactiveUIExtensionsScenarios,
            report);
        RunExtensionScenarioSet(
            nameof(ReactiveExtensionsComparisonBenchmarks.SystemReactiveScenarios),
            ReactiveExtensionsComparisonBenchmarks.SystemReactiveScenarios,
            report);
        RunExtensionScenarioSet(
            nameof(ReactiveExtensionsComparisonBenchmarks.R3Scenarios),
            ReactiveExtensionsComparisonBenchmarks.R3Scenarios,
            report);
        report.WriteLine("Extensions scenario smoke validation passed.");
    }

    /// <summary>Runs a named extension scenario set.</summary>
    /// <param name="name">The scenario set name.</param>
    /// <param name="scenarios">The scenarios to run.</param>
    /// <param name="report">The writer that receives the progress lines.</param>
    private static void RunExtensionScenarioSet(
        string name,
        IEnumerable<ReactiveExtensionsComparisonBenchmarks.ExtensionScenario> scenarios,
        TextWriter report)
    {
        foreach (var scenario in scenarios)
        {
            report.WriteLine($"{name}:{scenario}");
            _ = scenario.Run();
        }
    }
}
