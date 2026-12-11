# linearizable

Simple linearizability checker based on

>  M. P. Herlihy and J. M. Wing, "Linearizability: a correctness condition for concurrent objects",
>    ACM Transactions on Programming Languages and Systems. Volume 12, issue 3, pages 463 - 492.
    
as vulgarized by Guanzhou Hu (https://www.josehu.com/technical/2024/07/28/on-line-linearizability-checker.html)

See the module documentation for a guide on how to use this package.

## Correctness

`linearizable` has been demonstrated to provide the same linearizability results as [`Knossos`](https://github.com/jepsen-io/knossos), the linearizability checker that underlies Jepsen testing.
