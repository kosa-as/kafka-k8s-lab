using System;
using System.IO;
using System.Linq;
using System.Collections.Generic;
using PAT.Common.Classes.ModuleInterface;
using PAT.Common.Classes.Expressions.ExpressionClass;
class CheckRepetitions {
    static string[] Moves(ConfigurationBase c) {
        return c.MakeOneMove().Select(n=>n.Event + ":" + n.GlobalEnv.ToString()).OrderBy(s=>s).ToArray();
    }
    static void Main(string[] args) {
        string path=Path.GetFullPath(args[0]);
        int expected=int.Parse(args[1]);
        var spec=new PAT.CSP.ModuleFacade().ParseSpecification(File.ReadAllText(path),"",path);
        spec.LockSpecificationData();
        var stack=new Stack<ConfigurationBase>();
        stack.Push(spec.SimulationInitialization("M1"));
        var seen=new HashSet<string>();
        var restart=new Dictionary<string, ConfigurationBase>();
        int checkedCount=0, checkedEdges=0;
        while(stack.Count>0 && checkedCount<expected) {
            var c=stack.Pop();
            if(!seen.Add(c.GetID())) continue;
            if(((IntConstant)c.GlobalEnv.Variables["life"]).Value==0) {
                var key=c.GlobalEnv.GetID();
                ConfigurationBase original;
                if(restart.TryGetValue(key,out original)) {
                    var outgoing=Moves(c);
                    if(c.GlobalEnv.ToString()!=original.GlobalEnv.ToString() || !Moves(original).SequenceEqual(outgoing))
                        throw new Exception("Unexpected difference in restart configurations");
                    checkedCount++;
                    checkedEdges+=outgoing.Length;
                } else restart.Add(key,c);
            }
            foreach(var child in c.MakeOneMove()) stack.Push(child);
        }
        if(checkedCount!=expected) throw new Exception("Not all duplicated IDs correspond to life=0");
        Console.WriteLine("{0} {1}",checkedCount,checkedEdges);
    }
}
