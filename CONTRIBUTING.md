# Expectations for contributors

## Make your code easy to review

The openleadr-rs team has a limited amount of time to review contributions. You can help us by
structuring your pull request in atomic commits, using the commentary field to explain what you are
doing, and making an effort yourself to pass our CI checks. In short, you are the first reviewer of
your contribution.

## Respect free software/open source licenses

Since openleadr-rs is licensed very permissively (Apache 2.0 or MIT), for every contribution you
make, you have to ensure that it is either your original work, or a derived work from software that
falls under a free software/open source license that allows its inclusion in our repository. In the
latter case your contribution must have clear attributions so we can review whether we can include
it in our project.

## Use of generative artificial intelligence

Contributions clearly showing heavy use of generative AI, so-called "vibe coding", will be dismissed
out of hand.

There's nothing *inherently wrong* with using tool assistance while coding, including tools based on
generative AI. But when using AI to generate whole subroutines (or more) only based on prompts, it
becomes very hard to guarantee the previous two points: first, it is hard to tell whose original
work the contribution is; secondly, you are less able to perform a 'first review' of any code you
didn't write yourself.

Note that the issue tracker and pull request comment sections are in any case meant for
communication between users (and other stakeholders). If you want to incorporate output you obtained
from an LLM because you think it is useful for a contribution, disclose that it is LLM output, put
it in blockquotes (`> `) and state yourself what its implications are.

The text above is an adapted version of the sudo-rs contributing policy by the Trifecta Tech
Foundation. The original can be found at
[https://github.com/trifectatechfoundation/sudo-rs/CONTRIBUTING.md](https://github.com/trifectatechfoundation/sudo-rs/blob/476cb1f137b692831dbb82f623ba2cef75cff896/CONTRIBUTING.md)

# Developer Certificate of Origin

This project uses the Developer Certificate of Origin, therefore all commits messages must include
the line `Signed-off-by: Your Name <your.email@example.com>`, which can be added automatically by
git by using `git commit -s`. Commits without a sign-off message will not be accepted.

```
Developer Certificate of Origin
Version 1.1

Copyright (C) 2004, 2006 The Linux Foundation and its contributors.

Everyone is permitted to copy and distribute verbatim copies of this
license document, but changing it is not allowed.


Developer's Certificate of Origin 1.1

By making a contribution to this project, I certify that:

(a) The contribution was created in whole or in part by me and I
    have the right to submit it under the open source license
    indicated in the file; or

(b) The contribution is based upon previous work that, to the best
    of my knowledge, is covered under an appropriate open source
    license and I have the right under that license to submit that
    work with modifications, whether created in whole or in part
    by me, under the same open source license (unless I am
    permitted to submit under a different license), as indicated
    in the file; or

(c) The contribution was provided directly to me by some other
    person who certified (a), (b) or (c) and I have not modified
    it.

(d) I understand and agree that this project and the contribution
    are public and that a record of the contribution (including all
    personal information I submit with it, including my sign-off) is
    maintained indefinitely and may be redistributed consistent with
    this project or the open source license(s) involved.
```
