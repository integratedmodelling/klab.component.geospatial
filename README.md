# k.LAB Component Geospatial

[![License: AGPL v3](https://img.shields.io/badge/License-AGPL%20v3-blue.svg)](http://www.gnu.org/licenses/agpl-3.0)
[![Java Version](https://img.shields.io/badge/Java-21-orange)](https://openjdk.java.net/projects/jdk/21/)
[![Maven Central](https://img.shields.io/badge/Maven-1.0--SNAPSHOT-green)](https://search.maven.org/)

A k.LAB component for geospatial data and algorithms. Its WCS and STAC adapters contain data encoders. The WFS adapter is a scaffold in this version and its encoder produces no data.

The plugin adds the functionalities of the Horton Machine to k.LAB in the form of spatial contextualizers.

## Overview

## Installation

This component is part of the k.LAB services ecosystem. Install it on a Resources service using the Maven component import schema and a repository that hosts the matching snapshot.

```xml
<dependency>
    <groupId>org.integratedmodelling</groupId>
    <artifactId>klab.component.geospatial</artifactId>
    <version>1.0-SNAPSHOT</version>
</dependency>
```

## Usage
## Development

### Building the Project

```bash
mvn clean install
```

### Running Tests

```bash
mvn test
```

## License

This project is licensed under the GNU Affero General Public License (AGPL) version 3.0. See the [license text](http://www.gnu.org/licenses/agpl-3.0.en.html) for details.

## Contributors

- **Ferdinando Villa** - Lead Developer
    - Email: ferdinando.villa@bc3research.org
    - Organization: Basque Centre for Climate Change (BC3); IKERBASQUE
- **Iñigo Cobian** - Lead Developer
  - Email: inigo.cobian@bc3research.org
  - Organization: Basque Centre for Climate Change (BC3)

## Organization

**Integrated Modelling Partnership**  
Website: [integratedmodelling.org](http://www.integratedmodelling.org)

## Repository

- **Source Code**: [GitHub Repository](https://github.com/integratedmodelling/klab.component.geospatial)
- **Issue Tracking**: Use GitHub Issues for bug reports and feature requests

## Support

For questions, issues, or contributions, please visit the [k.LAB community resources](http://www.integratedmodelling.org) or create an issue in the GitHub repository.

---

*This component is part of the k.LAB semantic modeling platform for integrated assessment and environmental modeling.*
