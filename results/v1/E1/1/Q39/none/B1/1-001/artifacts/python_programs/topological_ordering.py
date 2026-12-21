def topological_ordering(nodes):
    ordered_nodes = [node for node in nodes if not node.incoming_nodes]

    for node in ordered_nodes:
        for nextnode in node.outgoing_nodes:
            if (
                set(nextnode.incoming_nodes).issubset(ordered_nodes)
                and nextnode not in ordered_nodes
            ):
                ordered_nodes.append(nextnode)

    return ordered_nodes


"""
Topological Sort

Input:
    nodes: A list of directed graph nodes

Precondition:
    The input graph is acyclic

Output:
    An OrderedSet containing the elements of nodes in an order that puts each node before all the nodes it has edges to
"""
