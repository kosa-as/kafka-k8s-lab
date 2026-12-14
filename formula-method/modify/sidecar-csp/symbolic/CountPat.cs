// Compare PAT configurations with distinct global valuations before LTL composition.
// The checked systems have only self-recursive leaf processes. A repeated valuation
// must therefore have the same labelled successors, even if PAT's control ID differs.
using System;
using System.IO;
using System.Linq;
using System.Collections.Generic;
using PAT.Common.Classes.ModuleInterface;

class CountPat {
    static string Val(ConfigurationBase c) {
        return c.GlobalEnv.ToString();
    }
    static string[] Moves(ConfigurationBase c) {
        return c.MakeOneMove().Select(x => x.Event + ":" + Val(x)).OrderBy(x => x).ToArray();
    }
    static void Main(string[] args) {
        string path = Path.GetFullPath(args[0]);
        var spec = new PAT.CSP.ModuleFacade().ParseSpecification(File.ReadAllText(path), "", path);
        spec.LockSpecificationData();
        var queue = new Stack<ConfigurationBase>();
        queue.Push(spec.SimulationInitialization(args[1]));
        var seen = new HashSet<string>();
        var valuations = new HashSet<string>();
        var duplicates = new Dictionary<string, ConfigurationBase>();
        long edges = 0, uniqueEdges = 0;
        while (queue.Count > 0) {
            var c = queue.Pop();
            if (!seen.Add(c.GetID())) continue;
            var key = Val(c);
            bool fresh = valuations.Add(key);
            if (!fresh) duplicates[key] = c;
            foreach (var n in c.MakeOneMove()) {
                edges++;
                if (fresh) uniqueEdges++;
                queue.Push(n);
            }
        }
        int ids = seen.Count;
        // Check all IDs sharing a valuation by regenerating their successors.
        if (duplicates.Count > 0) {
            queue.Push(spec.SimulationInitialization(args[1]));
            while (queue.Count > 0) {
                var c = queue.Pop();
                if (!seen.Remove(c.GetID())) continue;
                ConfigurationBase other;
                if (duplicates.TryGetValue(Val(c), out other) && !Moves(c).SequenceEqual(Moves(other)))
                    throw new Exception("Different transitions for identical global values.");
                foreach (var n in c.MakeOneMove()) queue.Push(n);
            }
        }
        Console.WriteLine("{0} {1} {2} {3}", valuations.Count, uniqueEdges, ids, edges);
    }
}
