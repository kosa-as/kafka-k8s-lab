// Independent enumeration using the original PAT CSP# semantics. No abstraction.
// Evaluate the safety implication on EACH sampling edge before deduplicating
// the destination. Other events can leave an old result in the same mailbox.
using System;
using System.Collections.Generic;
using System.IO;
using PAT.Common.Classes.ModuleInterface;
using PAT.Common.Classes.Expressions.ExpressionClass;

class CheckSamples {
    static int Value(ConfigurationBase c, string name) {
        return ((IntConstant)c.GlobalEnv.Variables[name]).Value;
    }

    static void Main(string[] args) {
        string path = Path.GetFullPath(args[0]);
        string sample = args[1], counter = args[2], result = args[3];
        int threshold = int.Parse(args[4]);
        var spec = new PAT.CSP.ModuleFacade().ParseSpecification(File.ReadAllText(path), "", path);
        spec.LockSpecificationData();
        var stack = new Stack<ConfigurationBase>();
        var seen = new HashSet<string>();
        var valuations = new HashSet<string>();
        long rawSteps = 0, extraSampleEdges = 0;
        stack.Push(spec.SimulationInitialization("M1"));
        long edges = 0, samples = 0, confirmed = 0, violations = 0;
        while (stack.Count > 0) {
            var c = stack.Pop();
            if (!seen.Add(c.GetID())) continue;
            bool first = valuations.Add(c.GlobalEnv.GetID());
            if (!first)
                Console.Error.WriteLine("Repeated valuation {0} {1} life={2}", c.GetID(), c.GlobalEnv.GetID(), Value(c, "life"));
            if (seen.Count % 500000 == 0)
                Console.Error.WriteLine("{0} {1} configurations", Path.GetFileName(path), seen.Count);
            foreach (var next in c.MakeOneMove()) {
                rawSteps++;
                if (first) edges++;
                if (next.Event == sample) {
                    if (!first) extraSampleEdges++;
                    samples++;
                    if (Value(c, counter) != Value(next, counter))
                        throw new Exception("Confirmation changed during sampling");
                    if (Value(next, counter) == threshold) {
                        confirmed++;
                        if (Value(next, result) != 2) violations++;
                    }
                }
                stack.Push(next);
            }
        }
        if (extraSampleEdges != 0)
            throw new Exception("Repeated valuation with sample edges: check raw IDs before comparing counts");
        Console.WriteLine("{0} {1} {2} {3} {4} {5} {6}", valuations.Count, edges,
                          samples, confirmed, violations, seen.Count, rawSteps);
    }
}
