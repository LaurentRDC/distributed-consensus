# Revision history for linearizability

## 0.2.1.0

* Much faster linearizability checking, especially on histories where many events overlap, by leveraging depth-first search (#39).
* Added a complete example, `doctest`-checked example as module documentation.

## 0.2.0.0

### Breaking changes

* Constructors `Model` and `Event` no longer have a `Mk` prefix.

## 0.1.0.0

* First version. Released on an unsuspecting world.
